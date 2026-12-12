//! Estado chaveado persistente baseado em Write-Ahead Log (WAL v1).
//!
//! Implementa o layout canônico descrito em `docs/wal-format.md`
//! (Plano Mestre, Parte VIII). Resumo:
//!
//! - **Cabeçalho do arquivo (16 bytes, little-endian):** `magic = b"SEWL"`,
//!   `version: u16 = 1`, `flags: u16 = 0`, `base_lsn: u64`.
//! - **Frame (23 bytes de cabeçalho + payload):** `crc32: u32` (sobre
//!   `frame[4..]`), `lsn: u64`, `op: u8`, `namespace_len: u16`, `key_len: u32`,
//!   `value_len: u32`, seguido de `namespace || key || value`.
//!
//! # Garantias
//!
//! - LSNs estritamente sequenciais (`base_lsn + 1, + 2, ...`), validados na recuperação.
//! - **Cauda incompleta** (crash durante a escrita do último frame) é truncada
//!   com estatísticas em [`RecoveryStats`] (política padrão
//!   [`RecoveryPolicy::TruncateIncompleteTail`]).
//! - **Corrupção** (CRC divergente, magic inválido, opcode desconhecido, LSN fora
//!   de sequência, comprimentos acima dos limites) **sempre** retorna erro —
//!   nunca um estado vazio silencioso.
//! - Durabilidade configurável por [`SyncPolicy`] (padrão: `fsync` a cada escrita).
//! - Um lock exclusivo lateral impede múltiplas instâncias escritoras do engine.
//! - Compactação e criação do arquivo são atômicas: arquivo temporário no mesmo
//!   diretório + `fsync` + rename durável (incluindo o diretório em Unix).

use std::collections::HashMap;
use std::fmt::Debug;
use std::fs::{File, OpenOptions};
use std::hash::Hash;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::error::{StreamEngineError, StreamError};
use crate::fs_support::ExclusiveFileLock;

/// Magic bytes do cabeçalho (`SEWL`).
pub const WAL_MAGIC: &[u8; 4] = b"SEWL";
/// Versão do formato gravada no cabeçalho.
pub const WAL_VERSION: u16 = 1;
/// Tamanho fixo do cabeçalho do arquivo.
pub const FILE_HEADER_SIZE: usize = 16;
/// Tamanho fixo do cabeçalho de cada frame.
pub const FRAME_HEADER_SIZE: usize = 23;

/// Comprimento máximo do namespace (1 KiB).
pub const MAX_NAMESPACE_LEN: usize = 1024;
/// Comprimento máximo da chave serializada (16 MiB).
pub const MAX_KEY_LEN: usize = 16 * 1024 * 1024;
/// Comprimento máximo do valor serializado (256 MiB).
pub const MAX_VALUE_LEN: usize = 256 * 1024 * 1024;

/// Opcode `Put`.
pub const OP_PUT: u8 = 0x01;
/// Opcode `Delete`.
pub const OP_DELETE: u8 = 0x02;
/// Opcode `ClearNamespace`.
pub const OP_CLEAR_NAMESPACE: u8 = 0x03;
/// Opcode `CheckpointMarker`.
pub const OP_CHECKPOINT_MARKER: u8 = 0x04;

/// Códigos de operação persistidos no WAL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WalOpCode {
    /// Insere/substitui uma chave.
    Put = OP_PUT,
    /// Remove uma chave.
    Delete = OP_DELETE,
    /// Remove todas as chaves do namespace.
    ClearNamespace = OP_CLEAR_NAMESPACE,
    /// Marca um checkpoint (payload = `checkpoint_id: u64` LE).
    CheckpointMarker = OP_CHECKPOINT_MARKER,
}

impl TryFrom<u8> for WalOpCode {
    type Error = u8;

    fn try_from(code: u8) -> Result<Self, Self::Error> {
        match code {
            OP_PUT => Ok(WalOpCode::Put),
            OP_DELETE => Ok(WalOpCode::Delete),
            OP_CLEAR_NAMESPACE => Ok(WalOpCode::ClearNamespace),
            OP_CHECKPOINT_MARKER => Ok(WalOpCode::CheckpointMarker),
            other => Err(other),
        }
    }
}

/// Política de tratamento de anomalias durante a recuperação do WAL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RecoveryPolicy {
    /// Trunca uma cauda incompleta no final do arquivo (crash durante a escrita
    /// do último frame). Corrupção (CRC, LSN, magic, opcode) é sempre erro.
    #[default]
    TruncateIncompleteTail,
    /// Modo estrito: qualquer cauda incompleta também é erro.
    Strict,
}

/// Política de sincronização física (`fsync`) das escritas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
    /// `sync_data` após cada mutação, antes de retornar (máxima durabilidade).
    #[default]
    EveryWrite,
    /// `sync_data` a cada *n* mutações; as pendentes podem se perder num crash.
    EveryNRecords(NonZeroUsize),
    /// Sincroniza apenas em [`DurableKeyedState::checkpoint`],
    /// [`DurableKeyedState::sync`], compactação ou `drop`.
    OnCheckpoint,
}

/// Estatísticas coletadas durante a recuperação do estado.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecoveryStats {
    /// Frames válidos reaplicados.
    pub records_recovered: usize,
    /// Maior LSN encontrado (0 se nenhum frame).
    pub high_lsn: u64,
    /// `base_lsn` lido do cabeçalho.
    pub base_lsn: u64,
    /// Se uma cauda incompleta foi truncada.
    pub torn_tail_truncated: bool,
    /// Bytes descartados pela truncagem da cauda.
    pub torn_tail_bytes: u64,
    /// Último `checkpoint_id` encontrado em um `CheckpointMarker`.
    pub last_checkpoint_id: Option<u64>,
    /// Se um arquivo temporário órfão de compactação/criação foi removido.
    pub stale_temp_removed: bool,
}

/// Estatísticas resultantes da compactação do WAL.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionStats {
    /// Frames `Put` gravados (= chaves vivas).
    pub keys_written: usize,
    /// Tamanho do arquivo antes da compactação.
    pub old_size_bytes: u64,
    /// Tamanho do arquivo compactado.
    pub new_size_bytes: u64,
    /// Novo `base_lsn` do cabeçalho.
    pub base_lsn: u64,
}

/// Aceita argumentos de chave por valor ou por referência.
pub trait KeyParam<K> {
    /// Converte o argumento na chave possuída.
    fn into_key(self) -> K;
}

impl<K> KeyParam<K> for K {
    fn into_key(self) -> K {
        self
    }
}

impl<K: Clone> KeyParam<K> for &K {
    fn into_key(self) -> K {
        self.clone()
    }
}

/// Aceita argumentos de valor por valor ou por referência.
pub trait ValParam<V> {
    /// Converte o argumento no valor possuído.
    fn into_val(self) -> V;
}

impl<V> ValParam<V> for V {
    fn into_val(self) -> V {
        self
    }
}

impl<V: Clone> ValParam<V> for &V {
    fn into_val(self) -> V {
        self.clone()
    }
}

/// Cabeçalho decodificado de um frame.
#[derive(Debug, Clone, Copy)]
struct FrameHeader {
    crc: u32,
    lsn: u64,
    op: u8,
    ns_len: usize,
    key_len: usize,
    val_len: usize,
}

impl FrameHeader {
    fn decode(b: &[u8; FRAME_HEADER_SIZE]) -> Self {
        Self {
            crc: u32::from_le_bytes([b[0], b[1], b[2], b[3]]),
            lsn: u64::from_le_bytes([b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11]]),
            op: b[12],
            ns_len: usize::from(u16::from_le_bytes([b[13], b[14]])),
            key_len: u32::from_le_bytes([b[15], b[16], b[17], b[18]]) as usize,
            val_len: u32::from_le_bytes([b[19], b[20], b[21], b[22]]) as usize,
        }
    }

    fn payload_len(&self) -> usize {
        self.ns_len + self.key_len + self.val_len
    }
}

fn corrupted(offset: u64, reason: impl Into<String>) -> StreamError {
    StreamError::Engine(StreamEngineError::WalCorrupted {
        offset,
        reason: reason.into(),
    })
}

fn build_file_header(base_lsn: u64) -> [u8; FILE_HEADER_SIZE] {
    let mut buf = [0u8; FILE_HEADER_SIZE];
    buf[0..4].copy_from_slice(WAL_MAGIC);
    buf[4..6].copy_from_slice(&WAL_VERSION.to_le_bytes());
    buf[6..8].copy_from_slice(&0u16.to_le_bytes());
    buf[8..16].copy_from_slice(&base_lsn.to_le_bytes());
    buf
}

/// Codifica um frame completo (cabeçalho + payload) num único buffer, para
/// que cada mutação seja uma única chamada `write_all`. Rejeita comprimentos
/// acima dos limites do formato (nunca trunca com `as`).
fn encode_frame(
    lsn: u64,
    op: WalOpCode,
    namespace: &[u8],
    key: &[u8],
    value: &[u8],
) -> Result<Vec<u8>, StreamError> {
    let too_big = |r: String| StreamError::Engine(StreamEngineError::Pipeline(r));
    check_lengths(namespace.len(), key.len(), value.len()).map_err(too_big)?;
    let ns_len = u16::try_from(namespace.len()).map_err(|e| too_big(e.to_string()))?;
    let key_len = u32::try_from(key.len()).map_err(|e| too_big(e.to_string()))?;
    let val_len = u32::try_from(value.len()).map_err(|e| too_big(e.to_string()))?;
    let mut frame =
        Vec::with_capacity(FRAME_HEADER_SIZE + namespace.len() + key.len() + value.len());
    frame.extend_from_slice(&[0u8; 4]);
    frame.extend_from_slice(&lsn.to_le_bytes());
    frame.push(op as u8);
    frame.extend_from_slice(&ns_len.to_le_bytes());
    frame.extend_from_slice(&key_len.to_le_bytes());
    frame.extend_from_slice(&val_len.to_le_bytes());
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.extend_from_slice(value);
    let crc = crc32fast::hash(&frame[4..]);
    frame[0..4].copy_from_slice(&crc.to_le_bytes());
    Ok(frame)
}

/// Incrementa um LSN detectando overflow (nunca reutiliza nem dá a volta).
fn next_lsn_after(lsn: u64) -> Result<u64, StreamError> {
    lsn.checked_add(1).ok_or_else(|| {
        StreamError::Engine(StreamEngineError::Other(
            "LSN esgotado (overflow de u64)".to_string(),
        ))
    })
}

/// Procura, nos bytes `tail` (a partir do início de um frame aparentemente
/// incompleto), um frame posterior **válido** com LSN `wanted` e CRC correto.
/// Se existir, o "frame incompleto" na verdade tem o comprimento corrompido:
/// truncar apagaria dados válidos, então isso deve ser tratado como corrupção.
fn later_valid_frame_exists(tail: &[u8], wanted: u64) -> bool {
    if tail.len() < 2 * FRAME_HEADER_SIZE {
        return false;
    }
    (1..=tail.len() - FRAME_HEADER_SIZE).any(|i| {
        let mut hb = [0u8; FRAME_HEADER_SIZE];
        hb.copy_from_slice(&tail[i..i + FRAME_HEADER_SIZE]);
        let h = FrameHeader::decode(&hb);
        if h.lsn != wanted || check_lengths(h.ns_len, h.key_len, h.val_len).is_err() {
            return false;
        }
        let end = i + FRAME_HEADER_SIZE + h.payload_len();
        end <= tail.len() && crc32fast::hash(&tail[i + 4..end]) == h.crc
    })
}

fn check_lengths(ns: usize, key: usize, val: usize) -> Result<(), String> {
    if ns > MAX_NAMESPACE_LEN {
        return Err(format!("namespace_len {ns} excede {MAX_NAMESPACE_LEN}"));
    }
    if key > MAX_KEY_LEN {
        return Err(format!("key_len {key} excede {MAX_KEY_LEN}"));
    }
    if val > MAX_VALUE_LEN {
        return Err(format!("value_len {val} excede {MAX_VALUE_LEN}"));
    }
    Ok(())
}

/// Valida a forma do payload exigida por cada opcode.
fn check_shape(op: WalOpCode, h: &FrameHeader) -> Result<(), &'static str> {
    if h.ns_len != 0 {
        return Err("namespace não-vazio não é suportado por DurableKeyedState v1");
    }
    match op {
        WalOpCode::Put => Ok(()),
        WalOpCode::Delete if h.val_len == 0 => Ok(()),
        WalOpCode::Delete => Err("Delete com value_len != 0"),
        WalOpCode::ClearNamespace if h.key_len == 0 && h.val_len == 0 => Ok(()),
        WalOpCode::ClearNamespace => Err("ClearNamespace com key/value não-vazios"),
        WalOpCode::CheckpointMarker if h.key_len == 0 && h.val_len == 8 => Ok(()),
        WalOpCode::CheckpointMarker => Err("CheckpointMarker deve ter key_len = 0 e value_len = 8"),
    }
}

/// Caminho temporário irmão do WAL (`<wal>.tmp`), no mesmo diretório/volume.
fn temp_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".tmp");
    PathBuf::from(name)
}

/// Sincroniza o diretório pai (necessário em Unix para tornar `rename` durável).
fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent() {
            let dir = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            File::open(dir)?.sync_all()?;
        }
    }
    #[cfg(not(unix))]
    {
        // Windows não permite abrir diretórios como `File`; o NTFS registra o
        // rename no journal de metadados.
        let _ = path;
    }
    Ok(())
}

/// Grava `header` + `frames` num temporário, faz `fsync` e o renomeia sobre `path`.
fn write_file_atomically(
    path: &Path,
    header: &[u8],
    frames: &[Vec<u8>],
) -> Result<u64, StreamError> {
    let tmp = temp_path(path);
    let result = (|| -> Result<u64, StreamError> {
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        let mut w = BufWriter::new(file);
        w.write_all(header)?;
        for f in frames {
            w.write_all(f)?;
        }
        let file = w.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        let len = file.metadata()?.len();
        drop(file);
        std::fs::rename(&tmp, path)?;
        sync_parent_dir(path)?;
        Ok(len)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// Resultado do replay de um arquivo existente.
struct Replay<K, V> {
    map: HashMap<K, V>,
    next_lsn: u64,
    base_lsn: u64,
    /// Offset para truncar a cauda incompleta, se houver.
    truncate_at: Option<u64>,
    stats: RecoveryStats,
}

/// Estado particionado por chave mantido em memória e persistido via WAL.
///
/// Implementa [`crate::state::StateBackend`] (alias [`crate::state::FileStateBackend`]).
#[derive(Debug)]
pub struct DurableKeyedState<K, V> {
    path: PathBuf,
    /// Mantém exclusividade num arquivo lateral estável durante a compactação.
    _lock: ExclusiveFileLock,
    /// `None` apenas transitoriamente durante a compactação (ou se a reabertura falhar).
    file: Option<File>,
    map: HashMap<K, V>,
    next_lsn: u64,
    base_lsn: u64,
    recovery_stats: RecoveryStats,
    sync_policy: SyncPolicy,
    unsynced: usize,
    last_checkpoint_id: Option<u64>,
    /// Uma falha de `fsync`/truncagem deixou o arquivo em estado indeterminado.
    poisoned: bool,
}

impl<K, V> DurableKeyedState<K, V> {
    /// Caminho do arquivo WAL.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Política de sincronização em uso.
    pub fn sync_policy(&self) -> SyncPolicy {
        self.sync_policy
    }

    /// Força `fsync` (`sync_data`) das escritas pendentes.
    pub fn sync(&mut self) -> Result<(), StreamError> {
        if self.unsynced == 0 {
            return Ok(());
        }
        let file = self.file_mut()?;
        if let Err(e) = file.sync_data() {
            self.poisoned = true;
            return Err(e.into());
        }
        self.unsynced = 0;
        Ok(())
    }

    fn file_mut(&mut self) -> Result<&mut File, StreamError> {
        if self.poisoned {
            return Err(StreamError::Engine(StreamEngineError::Io {
                path: Some(self.path.clone()),
                source: std::io::Error::other(
                    "WAL em estado indeterminado após falha de I/O; reabra o estado",
                ),
            }));
        }
        let path = &self.path;
        self.file.as_mut().ok_or_else(|| {
            StreamError::Engine(StreamEngineError::Io {
                path: Some(path.clone()),
                source: std::io::Error::other("arquivo WAL não está aberto"),
            })
        })
    }

    /// Anexa um frame já codificado. Em falha de escrita, trunca o arquivo de
    /// volta ao tamanho anterior para nunca deixar um frame parcial seguido de
    /// frames válidos (o que seria corrupção no meio do arquivo).
    fn append_frame(&mut self, frame: &[u8], following_lsn: u64) -> Result<(), StreamError> {
        let file = self.file_mut()?;
        let pos = file.seek(SeekFrom::End(0))?;
        if let Err(e) = file.write_all(frame) {
            let rollback = file
                .set_len(pos)
                .and_then(|()| file.seek(SeekFrom::Start(pos)));
            if rollback.is_err() {
                self.poisoned = true;
            }
            return Err(e.into());
        }
        self.next_lsn = following_lsn;
        self.unsynced += 1;
        let must_sync = match self.sync_policy {
            SyncPolicy::EveryWrite => true,
            SyncPolicy::EveryNRecords(n) => self.unsynced >= n.get(),
            SyncPolicy::OnCheckpoint => false,
        };
        if must_sync {
            self.sync()?;
        }
        Ok(())
    }
}

impl<K, V> DurableKeyedState<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    /// Abre ou cria o WAL com [`RecoveryPolicy::TruncateIncompleteTail`] e
    /// [`SyncPolicy::EveryWrite`].
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, StreamError> {
        Self::open_with_options(path, RecoveryPolicy::default(), SyncPolicy::default())
    }

    /// Abre ou cria o WAL com a política de recuperação dada.
    pub fn open_with_policy<P: AsRef<Path>>(
        path: P,
        policy: RecoveryPolicy,
    ) -> Result<Self, StreamError> {
        Self::open_with_options(path, policy, SyncPolicy::default())
    }

    /// Abre ou cria o WAL com políticas explícitas de recuperação e sincronização.
    pub fn open_with_options<P: AsRef<Path>>(
        path: P,
        policy: RecoveryPolicy,
        sync_policy: SyncPolicy,
    ) -> Result<Self, StreamError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let lock = ExclusiveFileLock::acquire(Path::new(&lock_path))?;

        // Um `<wal>.tmp` órfão é uma compactação/criação interrompida antes do
        // `rename`: o arquivo principal continua sendo a fonte de verdade.
        let tmp = temp_path(&path);
        let stale_temp_removed = tmp.exists();
        if stale_temp_removed {
            std::fs::remove_file(&tmp)?;
        }

        if !path.exists() {
            write_file_atomically(&path, &build_file_header(0), &[])?;
        }

        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        let replay = Self::replay(&mut file, policy)?;
        if let Some(at) = replay.truncate_at {
            file.set_len(at)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::End(0))?;

        let mut stats = replay.stats;
        stats.stale_temp_removed = stale_temp_removed;
        Ok(Self {
            path,
            _lock: lock,
            file: Some(file),
            map: replay.map,
            next_lsn: replay.next_lsn,
            base_lsn: replay.base_lsn,
            last_checkpoint_id: stats.last_checkpoint_id,
            recovery_stats: stats,
            sync_policy,
            unsynced: 0,
            poisoned: false,
        })
    }

    /// Lê e valida o arquivo inteiro, reconstruindo o mapa em memória.
    fn replay(file: &mut File, policy: RecoveryPolicy) -> Result<Replay<K, V>, StreamError> {
        let file_len = file.metadata()?.len();
        let mut stats = RecoveryStats::default();
        let mut map = HashMap::new();

        if file_len < FILE_HEADER_SIZE as u64 {
            // Arquivo vazio (pré-criado) ou cabeçalho truncado na criação. Como a
            // criação é atômica, um cabeçalho parcial só vem de versões antigas;
            // é aceito apenas se for prefixo exato de um cabeçalho novo (nenhum
            // dado pode ser perdido) e a política permitir.
            let mut partial = Vec::with_capacity(FILE_HEADER_SIZE);
            file.seek(SeekFrom::Start(0))?;
            file.read_to_end(&mut partial)?;
            let fresh = build_file_header(0);
            let is_prefix = fresh.starts_with(&partial);
            if partial.len() >= 4 && &partial[0..4] != WAL_MAGIC {
                let magic = u32::from_le_bytes([partial[0], partial[1], partial[2], partial[3]]);
                return Err(StreamError::Engine(StreamEngineError::InvalidWalMagic(
                    magic,
                )));
            }
            if !partial.is_empty() && (!is_prefix || policy == RecoveryPolicy::Strict) {
                return Err(corrupted(
                    0,
                    format!("cabeçalho incompleto ({file_len} de {FILE_HEADER_SIZE} bytes)"),
                ));
            }
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&fresh)?;
            file.sync_all()?;
            if !partial.is_empty() {
                stats.torn_tail_truncated = true;
                stats.torn_tail_bytes = file_len;
            }
            return Ok(Replay {
                map,
                next_lsn: 1,
                base_lsn: 0,
                truncate_at: None,
                stats,
            });
        }

        file.seek(SeekFrom::Start(0))?;
        let mut reader = BufReader::new(&mut *file);
        let mut header = [0u8; FILE_HEADER_SIZE];
        reader.read_exact(&mut header)?;
        if &header[0..4] != WAL_MAGIC {
            let magic = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
            return Err(StreamError::Engine(StreamEngineError::InvalidWalMagic(
                magic,
            )));
        }
        let version = u16::from_le_bytes([header[4], header[5]]);
        if version != WAL_VERSION {
            return Err(corrupted(
                4,
                format!("versão de WAL não suportada: esperada {WAL_VERSION}, obtida {version}"),
            ));
        }
        let flags = u16::from_le_bytes([header[6], header[7]]);
        if flags != 0 {
            return Err(corrupted(6, format!("flags não suportadas: {flags:#06x}")));
        }
        let base_lsn = u64::from_le_bytes([
            header[8], header[9], header[10], header[11], header[12], header[13], header[14],
            header[15],
        ]);
        stats.base_lsn = base_lsn;

        let mut next_lsn = next_lsn_after(base_lsn)?;
        let mut offset = FILE_HEADER_SIZE as u64;
        let mut truncate_at = None;

        while offset < file_len {
            let remaining = file_len - offset;
            if remaining < FRAME_HEADER_SIZE as u64 {
                truncate_at = Some(Self::torn_tail(policy, offset, remaining, &mut stats)?);
                break;
            }
            let mut hdr_bytes = [0u8; FRAME_HEADER_SIZE];
            reader.read_exact(&mut hdr_bytes)?;
            let h = FrameHeader::decode(&hdr_bytes);

            // Cabeçalho completo com comprimentos impossíveis é corrupção, não
            // cauda incompleta (evita truncar dados válidos posteriores).
            check_lengths(h.ns_len, h.key_len, h.val_len).map_err(|r| corrupted(offset, r))?;

            let total = (FRAME_HEADER_SIZE + h.payload_len()) as u64;
            if remaining < total {
                // Só é cauda incompleta se nenhum frame válido vier depois.
                let mut tail = hdr_bytes.to_vec();
                reader.read_to_end(&mut tail)?;
                if later_valid_frame_exists(&tail, next_lsn.saturating_add(1)) {
                    return Err(corrupted(
                        offset,
                        "comprimento de frame corrompido: há frames válidos após o frame incompleto",
                    ));
                }
                truncate_at = Some(Self::torn_tail(policy, offset, remaining, &mut stats)?);
                break;
            }

            let mut payload = vec![0u8; h.payload_len()];
            reader.read_exact(&mut payload)?;

            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&hdr_bytes[4..]);
            hasher.update(&payload);
            let actual = hasher.finalize();
            if actual != h.crc {
                return Err(StreamError::Engine(
                    StreamEngineError::WalChecksumMismatch {
                        seq: h.lsn,
                        expected: h.crc,
                        actual,
                    },
                ));
            }

            let op = WalOpCode::try_from(h.op).map_err(|op_code| {
                StreamError::Engine(StreamEngineError::InvalidWalOpCode {
                    seq: h.lsn,
                    op_code,
                })
            })?;
            if h.lsn != next_lsn {
                return Err(corrupted(
                    offset,
                    format!(
                        "LSN fora de sequência: esperado {next_lsn}, obtido {}",
                        h.lsn
                    ),
                ));
            }
            check_shape(op, &h).map_err(|r| corrupted(offset, r))?;

            let key_bytes = &payload[h.ns_len..h.ns_len + h.key_len];
            let val_bytes = &payload[h.ns_len + h.key_len..];
            match op {
                WalOpCode::Put => {
                    let key: K = bincode::deserialize(key_bytes)?;
                    let val: V = bincode::deserialize(val_bytes)?;
                    map.insert(key, val);
                }
                WalOpCode::Delete => {
                    let key: K = bincode::deserialize(key_bytes)?;
                    map.remove(&key);
                }
                WalOpCode::ClearNamespace => map.clear(),
                WalOpCode::CheckpointMarker => {
                    let mut id = [0u8; 8];
                    id.copy_from_slice(val_bytes);
                    stats.last_checkpoint_id = Some(u64::from_le_bytes(id));
                }
            }
            stats.records_recovered += 1;
            stats.high_lsn = h.lsn;
            next_lsn = next_lsn_after(h.lsn)?;
            offset += total;
        }

        Ok(Replay {
            map,
            next_lsn,
            base_lsn,
            truncate_at,
            stats,
        })
    }

    /// Trata uma cauda incompleta conforme a política; retorna o offset de truncagem.
    fn torn_tail(
        policy: RecoveryPolicy,
        offset: u64,
        remaining: u64,
        stats: &mut RecoveryStats,
    ) -> Result<u64, StreamError> {
        match policy {
            RecoveryPolicy::TruncateIncompleteTail => {
                stats.torn_tail_truncated = true;
                stats.torn_tail_bytes = remaining;
                Ok(offset)
            }
            RecoveryPolicy::Strict => Err(corrupted(
                offset,
                format!("cauda incompleta de {remaining} bytes (política Strict)"),
            )),
        }
    }

    fn write_op(&mut self, op: WalOpCode, key: &[u8], value: &[u8]) -> Result<u64, StreamError> {
        let lsn = self.next_lsn;
        let following = next_lsn_after(lsn)?;
        let frame = encode_frame(lsn, op, &[], key, value)?;
        self.append_frame(&frame, following)?;
        Ok(lsn)
    }

    /// Referência ao valor da chave, se existir.
    pub fn get_ref(&self, key: &K) -> Option<&V> {
        self.map.get(key)
    }

    /// Cópia do valor da chave (`Result` por compatibilidade com o encadeamento `?`).
    pub fn get(&self, key: &K) -> Result<Option<V>, StreamError> {
        Ok(self.map.get(key).cloned())
    }

    /// Insere/atualiza a chave: grava o frame `Put` (e sincroniza conforme a
    /// [`SyncPolicy`]) **antes** de alterar o mapa em memória.
    pub fn put<Q: KeyParam<K>, R: ValParam<V>>(
        &mut self,
        key: Q,
        value: R,
    ) -> Result<Option<V>, StreamError> {
        let key = key.into_key();
        let value = value.into_val();
        let key_bytes = bincode::serialize(&key)?;
        let val_bytes = bincode::serialize(&value)?;
        self.write_op(WalOpCode::Put, &key_bytes, &val_bytes)?;
        Ok(self.map.insert(key, value))
    }

    /// Remove a chave, gravando um frame `Delete` (nada é gravado se ela não existir).
    pub fn remove(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        if !self.map.contains_key(key) {
            return Ok(None);
        }
        let key_bytes = bincode::serialize(key)?;
        self.write_op(WalOpCode::Delete, &key_bytes, &[])?;
        Ok(self.map.remove(key))
    }

    /// Remove todas as chaves com um único frame `ClearNamespace`.
    pub fn clear(&mut self) -> Result<(), StreamError> {
        if self.map.is_empty() {
            return Ok(());
        }
        self.write_op(WalOpCode::ClearNamespace, &[], &[])?;
        self.map.clear();
        Ok(())
    }

    /// Grava um `CheckpointMarker` com `checkpoint_id` e sincroniza o arquivo
    /// (qualquer [`SyncPolicy`]); retorna o LSN do marcador.
    pub fn checkpoint(&mut self, checkpoint_id: u64) -> Result<u64, StreamError> {
        let lsn = self.write_op(
            WalOpCode::CheckpointMarker,
            &[],
            &checkpoint_id.to_le_bytes(),
        )?;
        self.sync()?;
        self.last_checkpoint_id = Some(checkpoint_id);
        Ok(lsn)
    }

    /// Último checkpoint registrado (gravado nesta sessão ou recuperado).
    pub fn last_checkpoint_id(&self) -> Option<u64> {
        self.last_checkpoint_id
    }

    /// Se a chave existe.
    pub fn contains_key(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    /// Quantidade de chaves vivas.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Se não há chaves vivas.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Iterador sobre as chaves vivas.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.map.keys()
    }

    /// Iterador sobre os pares vivos.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.map.iter()
    }

    /// Cópia do mapa vivo (útil para comparar estados).
    pub fn snapshot(&self) -> HashMap<K, V> {
        self.map.clone()
    }

    /// Estatísticas da última recuperação.
    pub fn recovery_stats(&self) -> &RecoveryStats {
        &self.recovery_stats
    }

    /// `base_lsn` atual do cabeçalho.
    pub fn base_lsn(&self) -> u64 {
        self.base_lsn
    }

    /// Próximo LSN a ser atribuído.
    pub fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    /// Compacta o WAL de forma atômica e segura contra crash:
    ///
    /// 1. sincroniza as escritas pendentes do arquivo atual;
    /// 2. grava `<wal>.tmp` com cabeçalho `base_lsn = next_lsn - 1`, um `Put` por
    ///    chave viva (LSNs `base_lsn + 1, + 2, ...`) e, se houver, o último
    ///    `CheckpointMarker`;
    /// 3. `sync_all` do temporário, fecha o arquivo atual, `rename` sobre o WAL
    ///    e `fsync` do diretório (Unix);
    /// 4. reabre o WAL.
    ///
    /// Um crash antes do `rename` deixa o WAL original intacto (o `.tmp` órfão é
    /// removido na próxima abertura); depois dele, o arquivo novo é completo.
    pub fn compact(&mut self) -> Result<CompactionStats, StreamError> {
        self.sync()?;
        let old_size_bytes = self.file_mut()?.metadata()?.len();
        // `next_lsn >= 1` sempre (começa em `base_lsn + 1`).
        let base_lsn = self.next_lsn.saturating_sub(1);

        let mut frames = Vec::with_capacity(self.map.len() + 1);
        let mut lsn = base_lsn;
        for (k, v) in &self.map {
            let key_bytes = bincode::serialize(k)?;
            let val_bytes = bincode::serialize(v)?;
            lsn = next_lsn_after(lsn)?;
            frames.push(encode_frame(
                lsn,
                WalOpCode::Put,
                &[],
                &key_bytes,
                &val_bytes,
            )?);
        }
        let keys_written = frames.len();
        if let Some(id) = self.last_checkpoint_id {
            lsn = next_lsn_after(lsn)?;
            frames.push(encode_frame(
                lsn,
                WalOpCode::CheckpointMarker,
                &[],
                &[],
                &id.to_le_bytes(),
            )?);
        }
        let following = next_lsn_after(lsn)?;

        // No Windows o arquivo de destino não pode estar aberto durante o rename.
        drop(self.file.take());
        let written = write_file_atomically(&self.path, &build_file_header(base_lsn), &frames);

        // Reabre o WAL vigente (novo se o rename ocorreu, original caso contrário).
        match OpenOptions::new().read(true).write(true).open(&self.path) {
            Ok(mut f) => {
                f.seek(SeekFrom::End(0))?;
                self.file = Some(f);
            }
            Err(e) => {
                self.poisoned = true;
                return Err(e.into());
            }
        }
        let new_size_bytes = written?;

        self.base_lsn = base_lsn;
        self.next_lsn = following;
        self.unsynced = 0;
        Ok(CompactionStats {
            keys_written,
            old_size_bytes,
            new_size_bytes,
            base_lsn,
        })
    }
}

impl<K, V> Drop for DurableKeyedState<K, V> {
    fn drop(&mut self) {
        // Melhor esforço para políticas que adiam o fsync.
        if self.unsynced > 0 && !self.poisoned {
            if let Some(f) = self.file.as_mut() {
                let _ = f.sync_data();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    type State = DurableKeyedState<String, i64>;

    fn s(v: &str) -> String {
        v.to_string()
    }

    #[test]
    fn durable_state_roundtrip() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("roundtrip.wal");

        let before = {
            let mut state = State::open(&wal_path).unwrap();
            assert!(state.is_empty());
            state.put(s("k1"), 100).unwrap();
            state.put(s("k2"), 200).unwrap();
            state.put(s("k3"), 300).unwrap();
            assert_eq!(state.len(), 3);
            assert_eq!(state.get_ref(&s("k1")), Some(&100));
            assert_eq!(state.get(&s("k2")).unwrap(), Some(200));
            state.snapshot()
        };

        let state = State::open(&wal_path).unwrap();
        assert_eq!(state.snapshot(), before);
        assert_eq!(state.recovery_stats().records_recovered, 3);
        assert_eq!(state.recovery_stats().high_lsn, 3);
        assert!(!state.recovery_stats().torn_tail_truncated);
        assert_eq!(state.next_lsn(), 4);
    }

    #[test]
    fn wal_rejects_a_second_writer_until_the_first_is_dropped() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("exclusive.wal");
        let first = State::open(&wal_path).unwrap();

        assert!(State::open(&wal_path).is_err());
        drop(first);

        let reopened = State::open(&wal_path).unwrap();
        assert!(reopened.is_empty());
    }

    #[test]
    fn durable_state_compaction_and_reopen() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("compact.wal");

        let mut state: DurableKeyedState<String, String> =
            DurableKeyedState::open(&wal_path).unwrap();
        state.put(s("a"), s("v1")).unwrap();
        state.put(s("b"), s("v2")).unwrap();
        state.put(s("a"), s("v3")).unwrap();
        state.remove(&s("b")).unwrap();
        state.put(s("c"), s("v4")).unwrap();
        let before = state.snapshot();

        let initial_size = std::fs::metadata(&wal_path).unwrap().len();
        let stats = state.compact().unwrap();
        assert_eq!(stats.keys_written, 2);
        assert_eq!(stats.old_size_bytes, initial_size);
        assert!(stats.new_size_bytes < stats.old_size_bytes);
        assert_eq!(stats.base_lsn, 5);
        assert_eq!(state.next_lsn(), 8);
        assert_eq!(state.snapshot(), before);
        assert!(!temp_path(&wal_path).exists());

        // Escritas após a compactação continuam a sequência de LSN.
        state.put(s("d"), s("v5")).unwrap();
        drop(state);

        let reopened: DurableKeyedState<String, String> =
            DurableKeyedState::open(&wal_path).unwrap();
        assert_eq!(reopened.base_lsn(), 5);
        assert_eq!(reopened.len(), 3);
        assert_eq!(reopened.get(&s("a")).unwrap(), Some(s("v3")));
        assert_eq!(reopened.get(&s("b")).unwrap(), None);
        assert_eq!(reopened.get(&s("c")).unwrap(), Some(s("v4")));
        assert_eq!(reopened.get(&s("d")).unwrap(), Some(s("v5")));
        assert_eq!(reopened.recovery_stats().high_lsn, 8);
    }

    #[test]
    fn durable_state_truncates_torn_tail_but_rejects_mid_corruption() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("torn.wal");
        {
            let mut state = State::open(&wal_path).unwrap();
            state.put(s("valid1"), 1).unwrap();
            state.put(s("valid2"), 2).unwrap();
        }
        let valid_len = std::fs::metadata(&wal_path).unwrap().len();

        // 1. Cauda menor que um cabeçalho de frame.
        {
            let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
            f.write_all(&[0xAA; 10]).unwrap();
        }
        {
            let state = State::open(&wal_path).unwrap();
            assert_eq!(state.len(), 2);
            assert_eq!(state.get(&s("valid1")).unwrap(), Some(1));
            assert_eq!(state.get(&s("valid2")).unwrap(), Some(2));
            assert!(state.recovery_stats().torn_tail_truncated);
            assert_eq!(state.recovery_stats().torn_tail_bytes, 10);
        }
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), valid_len);

        // 2. Cabeçalho completo declarando 100 bytes, mas só 10 gravados.
        {
            let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
            let mut hdr = [0u8; FRAME_HEADER_SIZE];
            hdr[4..12].copy_from_slice(&3u64.to_le_bytes());
            hdr[12] = OP_PUT;
            hdr[15..19].copy_from_slice(&50u32.to_le_bytes());
            hdr[19..23].copy_from_slice(&50u32.to_le_bytes());
            f.write_all(&hdr).unwrap();
            f.write_all(&[0xBB; 10]).unwrap();
        }
        {
            let state = State::open(&wal_path).unwrap();
            assert_eq!(state.len(), 2);
            assert!(state.recovery_stats().torn_tail_truncated);
            assert_eq!(
                state.recovery_stats().torn_tail_bytes,
                (FRAME_HEADER_SIZE + 10) as u64
            );
        }
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), valid_len);

        // 3. Corrupção no payload do primeiro frame: erro, nunca estado vazio.
        let mut data = std::fs::read(&wal_path).unwrap();
        data[FILE_HEADER_SIZE + FRAME_HEADER_SIZE + 1] ^= 0xFF;
        std::fs::write(&wal_path, &data).unwrap();

        match State::open(&wal_path) {
            Err(StreamError::Engine(StreamEngineError::WalChecksumMismatch {
                seq,
                expected,
                actual,
            })) => {
                assert_eq!(seq, 1);
                assert_ne!(expected, actual);
            }
            other => panic!("esperado WalChecksumMismatch, obtido: {other:?}"),
        }
        // O arquivo corrompido não foi truncado.
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), valid_len);
    }

    #[test]
    fn durable_state_strict_policy_rejects_torn_tail() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("strict.wal");
        {
            let mut state = State::open(&wal_path).unwrap();
            state.put(s("k1"), 1).unwrap();
        }
        {
            let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
            f.write_all(&[0xFF; 5]).unwrap();
        }
        let res = State::open_with_policy(&wal_path, RecoveryPolicy::Strict);
        assert!(matches!(
            res,
            Err(StreamError::Engine(StreamEngineError::WalCorrupted { .. }))
        ));
    }

    #[test]
    fn durable_state_invalid_magic() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("bad_magic.wal");
        std::fs::write(
            &wal_path,
            b"BADM\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00",
        )
        .unwrap();
        match State::open(&wal_path) {
            Err(StreamError::Engine(StreamEngineError::InvalidWalMagic(m))) => {
                assert_eq!(m, u32::from_le_bytes(*b"BADM"));
            }
            other => panic!("esperado InvalidWalMagic, obtido: {other:?}"),
        }
    }

    #[test]
    fn durable_state_rejects_lsn_gap_and_huge_lengths() {
        let dir = tempdir().unwrap();

        // Frame com CRC válido mas LSN fora de sequência.
        let gap = dir.path().join("gap.wal");
        let mut bytes = build_file_header(0).to_vec();
        bytes.extend(encode_frame(1, WalOpCode::ClearNamespace, &[], &[], &[]).unwrap());
        bytes.extend(encode_frame(3, WalOpCode::ClearNamespace, &[], &[], &[]).unwrap());
        std::fs::write(&gap, &bytes).unwrap();
        assert!(matches!(
            State::open(&gap),
            Err(StreamError::Engine(StreamEngineError::WalCorrupted { .. }))
        ));

        // Cabeçalho completo com comprimento impossível: corrupção, não cauda.
        let huge = dir.path().join("huge.wal");
        let mut bytes = build_file_header(0).to_vec();
        let mut hdr = [0u8; FRAME_HEADER_SIZE];
        hdr[4..12].copy_from_slice(&1u64.to_le_bytes());
        hdr[12] = OP_PUT;
        hdr[15..19].copy_from_slice(&u32::MAX.to_le_bytes());
        bytes.extend_from_slice(&hdr);
        std::fs::write(&huge, &bytes).unwrap();
        assert!(matches!(
            State::open(&huge),
            Err(StreamError::Engine(StreamEngineError::WalCorrupted { .. }))
        ));
        assert_eq!(
            std::fs::metadata(&huge).unwrap().len(),
            (FILE_HEADER_SIZE + FRAME_HEADER_SIZE) as u64
        );
    }

    #[test]
    fn durable_state_corrupted_length_mid_file_is_error_not_truncation() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("midlen.wal");
        let mut bytes = build_file_header(0).to_vec();
        for lsn in 1..=3 {
            bytes.extend(encode_frame(lsn, WalOpCode::ClearNamespace, &[], &[], &[]).unwrap());
        }
        // key_len do frame 2 corrompido para 1000 (dentro do limite): parece
        // um frame incompleto, mas o frame 3 válido vem depois.
        let f2 = FILE_HEADER_SIZE + FRAME_HEADER_SIZE;
        bytes[f2 + 15..f2 + 19].copy_from_slice(&1000u32.to_le_bytes());
        std::fs::write(&wal_path, &bytes).unwrap();

        assert!(matches!(
            State::open(&wal_path),
            Err(StreamError::Engine(StreamEngineError::WalCorrupted { .. }))
        ));
        assert_eq!(
            std::fs::metadata(&wal_path).unwrap().len(),
            bytes.len() as u64,
            "nenhum byte pode ser truncado"
        );
    }

    #[test]
    fn durable_state_clear_checkpoint_and_compaction_keep_marker() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("clear.wal");
        {
            let mut state = State::open(&wal_path).unwrap();
            state.put(s("x"), 1).unwrap();
            state.put(s("y"), 2).unwrap();
            state.clear().unwrap();
            state.put(s("z"), 3).unwrap();
            assert_eq!(state.checkpoint(42).unwrap(), 5);
            assert_eq!(state.last_checkpoint_id(), Some(42));
        }
        {
            let mut state = State::open(&wal_path).unwrap();
            assert_eq!(state.len(), 1);
            assert_eq!(state.get_ref(&s("z")), Some(&3));
            assert_eq!(state.recovery_stats().last_checkpoint_id, Some(42));
            state.compact().unwrap();
        }
        let state = State::open(&wal_path).unwrap();
        assert_eq!(state.len(), 1);
        assert_eq!(state.last_checkpoint_id(), Some(42));
        assert_eq!(state.base_lsn(), 5);
        assert_eq!(state.next_lsn(), 8);
    }

    #[test]
    fn durable_state_removes_stale_temp_and_handles_empty_file() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("stale.wal");
        {
            let mut state = State::open(&wal_path).unwrap();
            state.put(s("k"), 7).unwrap();
        }
        // Simula crash no meio de uma compactação (antes do rename).
        std::fs::write(temp_path(&wal_path), b"lixo parcial").unwrap();
        let state = State::open(&wal_path).unwrap();
        assert!(state.recovery_stats().stale_temp_removed);
        assert_eq!(state.get_ref(&s("k")), Some(&7));
        assert!(!temp_path(&wal_path).exists());

        // Arquivo pré-criado vazio é inicializado com um cabeçalho válido.
        let empty = dir.path().join("empty.wal");
        std::fs::write(&empty, b"").unwrap();
        let state = State::open(&empty).unwrap();
        assert!(state.is_empty());
        assert_eq!(
            std::fs::metadata(&empty).unwrap().len(),
            FILE_HEADER_SIZE as u64
        );

        // Cabeçalho parcial que não é prefixo válido: erro.
        let junk = dir.path().join("junk.wal");
        std::fs::write(&junk, b"XYZ").unwrap();
        assert!(State::open(&junk).is_err());
    }

    #[test]
    fn durable_error_enums_convert_both_ways() {
        let e: StreamError = StreamEngineError::InvalidWalMagic(7).into();
        assert!(matches!(
            e,
            StreamError::Engine(StreamEngineError::InvalidWalMagic(7))
        ));
        let back: StreamEngineError = e.into();
        assert!(matches!(back, StreamEngineError::InvalidWalMagic(7)));

        let p: StreamEngineError = StreamError::Pipeline("x".into()).into();
        assert!(matches!(p, StreamEngineError::Pipeline(ref s) if s == "x"));

        let io = || std::io::Error::new(std::io::ErrorKind::NotFound, "nada");
        assert!(matches!(StreamError::from(io()), StreamError::Io(_)));
        assert!(matches!(
            StreamEngineError::from(io()),
            StreamEngineError::Io { path: None, .. }
        ));
    }

    #[test]
    fn durable_state_on_checkpoint_sync_policy_persists_on_drop() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("lazy.wal");
        {
            let mut state = State::open_with_options(
                &wal_path,
                RecoveryPolicy::default(),
                SyncPolicy::OnCheckpoint,
            )
            .unwrap();
            assert_eq!(state.sync_policy(), SyncPolicy::OnCheckpoint);
            state.put(s("a"), 1).unwrap();
            state.put(s("b"), 2).unwrap();
            state.sync().unwrap();
            state.put(s("c"), 3).unwrap();
        }
        let state = State::open(&wal_path).unwrap();
        assert_eq!(state.len(), 3);
    }
}
