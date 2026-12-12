//! Checkpoint barriers (Chandy-Lamport / Flink-style) com snapshot de
//! offsets **e** keyed window state (tumbling, sliding e session).
//!
//! # Consistência
//! Um snapshot captura, no mesmo ponto da barreira:
//! - as **posições de origem** (`committed_offsets`) cobertas pelo estado, ou
//!   seja, todo record com offset `<=` posição já está refletido no estado das
//!   janelas ou já foi emitido ao sink;
//! - o estado das janelas (acumuladores por chave/janela + watermark).
//!
//! Restaurar estado + posições e retomar a fonte em `posição + 1` produz a
//! mesma saída de uma execução ininterrupta (estado exactly-once). A entrega
//! ponta a ponta é exactly-once apenas com um sink transacional
//! ([`crate::sink::TwoPhaseCommitDriver`]); com sinks comuns é at-least-once.
//!
//! Snapshots são checkpoints de recuperação (não savepoints portáveis):
//! o formato é versionado e ligado a esta versão do engine. Campos novos usam
//! `#[serde(default)]`, então `chk-*.json` antigos continuam legíveis.

use crate::error::StreamError;
use crate::offset::OffsetStore;
use crate::operator::{SessionWindow, SlidingWindow, TumblingWindow, WindowAcc};
use crate::types::Offset;
use serde::{de::DeserializeOwned, Serialize};
use std::collections::HashMap;
use std::hash::Hash;
use std::io::Write;
use std::path::{Path, PathBuf};
use thiserror::Error;

/// Versão do formato dos snapshots de estado de janela.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 1;

/// Tamanho máximo aceito para um `chk-*.json` (proteção contra arquivos
/// gigantes/corrompidos antes de alocar memória).
pub const MAX_SNAPSHOT_BYTES: u64 = 256 * 1024 * 1024;

/// Quantos snapshots o [`CheckpointCoordinator`] retém em memória.
pub const MAX_RETAINED_SNAPSHOTS: usize = 8;

/// Erros tipados de checkpoint/restore e do protocolo 2PC.
///
/// Convertidos para [`StreamError`] (como `StreamError::Io` com
/// `ErrorKind::InvalidData`); use [`checkpoint_error`] para recuperar a
/// variante tipada a partir de um `StreamError`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CheckpointError {
    #[error("checkpoint incompatível: format_version {found} != {expected}")]
    FormatVersion { found: u32, expected: u32 },
    #[error("checkpoint incompatível: snapshot contém estado {found}, mas o operador usa janela {expected}")]
    WindowKindMismatch {
        expected: &'static str,
        found: &'static str,
    },
    #[error("checkpoint incompatível: tamanho de janela {found} ms != {expected} ms")]
    WindowSizeMismatch { expected: i64, found: i64 },
    #[error("checkpoint incompatível: slide {found} ms != {expected} ms")]
    SlideMismatch { expected: i64, found: i64 },
    #[error("checkpoint incompatível: gap de sessão {found} ms != {expected} ms")]
    GapMismatch { expected: i64, found: i64 },
    #[error("checkpoint corrompido: {0}")]
    CorruptState(String),
    #[error("checkpoint fora de ordem: id {got} <= último {last}")]
    OutOfOrderCheckpoint { last: u64, got: u64 },
    #[error("checkpoint desconhecido: id {checkpoint_id} não foi iniciado")]
    UnknownCheckpoint { checkpoint_id: u64 },
    #[error("offsets incompatíveis: partição {partition} já commitada em {store}, à frente do checkpoint ({checkpoint})")]
    OffsetsAhead {
        partition: u32,
        store: u64,
        checkpoint: u64,
    },
    #[error("snapshot grande demais: {bytes} bytes (máximo {max})")]
    SnapshotTooLarge { bytes: u64, max: u64 },
    #[error("transação {txn_id} em estado {state} não aceita {operation}")]
    InvalidTransactionState {
        txn_id: u64,
        state: String,
        operation: &'static str,
    },
}

impl From<CheckpointError> for StreamError {
    fn from(e: CheckpointError) -> Self {
        StreamError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
}

/// Recupera o [`CheckpointError`] tipado embutido em um [`StreamError`].
pub fn checkpoint_error(err: &StreamError) -> Option<&CheckpointError> {
    match err {
        StreamError::Io(e) => e.get_ref()?.downcast_ref::<CheckpointError>(),
        _ => None,
    }
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct CheckpointBarrier {
    pub checkpoint_id: u64,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct CheckpointSnapshot {
    pub barrier: CheckpointBarrier,
    /// Posições de origem (partição → offset) cobertas por este checkpoint.
    pub committed_offsets: HashMap<u32, u64>,
    pub keyed_state_size: usize,
    pub note: String,
    /// Keyed window state tumbling (`None` = sem estado tumbling).
    #[serde(default)]
    pub window_state: Option<WindowStateSnapshot<serde_json::Value>>,
    /// Estado de janelas sliding (`None` em snapshots antigos ou de outro tipo).
    #[serde(default)]
    pub sliding_state: Option<SlidingStateSnapshot>,
    /// Estado de janelas session (`None` em snapshots antigos ou de outro tipo).
    #[serde(default)]
    pub session_state: Option<SessionStateSnapshot>,
    /// Estados auxiliares de operadores (SABA, IntervalJoin, CoGroup, AsyncIo).
    #[serde(default)]
    pub operator_states: HashMap<String, serde_json::Value>,
}

impl CheckpointSnapshot {
    /// Tipo de janela cujo estado está no snapshot (`None` = só offsets).
    pub fn state_kind(&self) -> Option<&'static str> {
        if self.window_state.is_some() {
            Some("tumbling")
        } else if self.sliding_state.is_some() {
            Some("sliding")
        } else if self.session_state.is_some() {
            Some("session")
        } else {
            None
        }
    }

    /// Falha com [`CheckpointError::WindowKindMismatch`] se o snapshot tiver
    /// estado de um tipo de janela diferente de `expected`
    /// (`"tumbling"`, `"sliding"` ou `"session"`). Snapshot só de offsets passa.
    pub fn ensure_state_kind(&self, expected: &'static str) -> crate::error::Result<()> {
        match self.state_kind() {
            Some(found) if found != expected => {
                Err(CheckpointError::WindowKindMismatch { expected, found }.into())
            }
            _ => Ok(()),
        }
    }

    /// Estado de janelas e operadores do snapshot como [`StateBundle`].
    pub fn bundle(&self) -> StateBundle {
        StateBundle {
            window_state: self.window_state.clone(),
            sliding_state: self.sliding_state.clone(),
            session_state: self.session_state.clone(),
            operator_states: self.operator_states.clone(),
        }
    }

    /// Desserializa o estado auxiliar de um operador salvo por nome (`saba`, `interval_join`, `cogroup`, `async_io`).
    pub fn operator_state<T: DeserializeOwned>(&self, name: &str) -> crate::error::Result<Option<T>> {
        match self.operator_states.get(name) {
            Some(val) => Ok(Some(serde_json::from_value(val.clone())?)),
            None => Ok(None),
        }
    }
}

/// Acumulador serializável (espelho de `WindowAcc`).
#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct AccSnapshot {
    pub count: i64,
    pub sum: i64,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub max_offset: Option<Offset>,
}

impl AccSnapshot {
    /// Valida invariantes mínimas (contagem não negativa; min/max presentes
    /// sse houver elementos).
    fn validate(&self) -> crate::error::Result<()> {
        let consistent = self.count >= 0
            && (self.count > 0) == self.min.is_some()
            && self.min.is_some() == self.max.is_some();
        if consistent {
            Ok(())
        } else {
            Err(CheckpointError::CorruptState(format!(
                "acumulador inválido: count={} min={:?} max={:?}",
                self.count, self.min, self.max
            ))
            .into())
        }
    }
}

impl From<&WindowAcc> for AccSnapshot {
    fn from(a: &WindowAcc) -> Self {
        Self {
            count: a.count,
            sum: a.sum,
            min: a.min,
            max: a.max,
            max_offset: a.max_offset,
        }
    }
}
impl From<AccSnapshot> for WindowAcc {
    fn from(a: AccSnapshot) -> Self {
        WindowAcc {
            count: a.count,
            sum: a.sum,
            min: a.min,
            max: a.max,
            max_offset: a.max_offset,
        }
    }
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct WindowEntry<K> {
    pub key: K,
    pub window_start: i64,
    pub acc: AccSnapshot,
}

/// Estado completo de um `TumblingWindow` (ordenado deterministicamente).
#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct WindowStateSnapshot<K> {
    pub format_version: u32,
    pub window_ms: i64,
    pub watermark: Option<i64>,
    pub entries: Vec<WindowEntry<K>>,
}

/// Uma janela sliding `(key, window_start)` com acumulador.
#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq)]
pub struct SlidingEntry {
    pub key: serde_json::Value,
    pub window_start: i64,
    pub acc: AccSnapshot,
    /// Já disparou e está retida por allowed lateness (late firings futuros).
    #[serde(default)]
    pub fired: bool,
}

/// Estado completo de um `SlidingWindow`.
#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq)]
pub struct SlidingStateSnapshot {
    pub format_version: u32,
    pub size_ms: i64,
    pub slide_ms: i64,
    pub watermark: Option<i64>,
    pub entries: Vec<SlidingEntry>,
}

/// Uma sessão `[start, max_event + gap)` de uma chave.
#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq)]
pub struct SessionEntry {
    pub key: serde_json::Value,
    pub start: i64,
    pub max_event: i64,
    pub acc: AccSnapshot,
    /// Já disparou e está retida por allowed lateness.
    #[serde(default)]
    pub fired: bool,
}

pub type SlidingWindowState = SlidingStateSnapshot;
pub type SessionWindowState = SessionStateSnapshot;

pub fn capture_sliding_snapshot<K: Eq + Hash + Clone + Serialize>(
    w: &SlidingWindow<K>,
) -> crate::error::Result<SlidingWindowState> {
    capture_sliding_state(w)
}

pub fn restore_sliding_snapshot<K: Eq + Hash + Clone + DeserializeOwned>(
    s: &SlidingWindowState,
    w: &mut SlidingWindow<K>,
) -> crate::error::Result<()> {
    restore_sliding_state(w, s)
}

pub fn capture_session_snapshot<K: Eq + Hash + Clone + Serialize>(
    w: &SessionWindow<K>,
) -> crate::error::Result<SessionWindowState> {
    capture_session_state(w)
}

pub fn restore_session_snapshot<K: Eq + Hash + Clone + DeserializeOwned>(
    s: &SessionWindowState,
    w: &mut SessionWindow<K>,
) -> crate::error::Result<()> {
    restore_session_state(w, s)
}

/// Estado completo de um `SessionWindow`.
#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq)]
pub struct SessionStateSnapshot {
    pub format_version: u32,
    pub gap_ms: i64,
    pub watermark: Option<i64>,
    pub entries: Vec<SessionEntry>,
}

fn check_version(found: u32) -> crate::error::Result<()> {
    if found != SNAPSHOT_FORMAT_VERSION {
        return Err(CheckpointError::FormatVersion {
            found,
            expected: SNAPSHOT_FORMAT_VERSION,
        }
        .into());
    }
    Ok(())
}

/// Captura o keyed window state de `w`.
pub fn capture_window_state<K>(
    w: &TumblingWindow<K>,
) -> crate::error::Result<WindowStateSnapshot<serde_json::Value>>
where
    K: Eq + Hash + Clone + Serialize,
{
    let mut entries = w
        .export_state()
        .into_iter()
        .map(|(k, ws, acc)| {
            Ok(WindowEntry {
                key: serde_json::to_value(&k)?,
                window_start: ws,
                acc: AccSnapshot::from(&acc),
            })
        })
        .collect::<crate::error::Result<Vec<_>>>()?;
    entries.sort_by_cached_key(|e| (e.window_start, e.key.to_string()));
    Ok(WindowStateSnapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        window_ms: w.window_ms,
        watermark: w.watermark.current(),
        entries,
    })
}

/// Restaura o keyed window state em `w` (substitui o estado atual).
///
/// Erros tipados: [`CheckpointError::FormatVersion`] e
/// [`CheckpointError::WindowSizeMismatch`]. Nada é alterado em caso de erro.
pub fn restore_window_state<K>(
    w: &mut TumblingWindow<K>,
    snap: &WindowStateSnapshot<serde_json::Value>,
) -> crate::error::Result<()>
where
    K: Eq + Hash + Clone + DeserializeOwned,
{
    check_version(snap.format_version)?;
    if snap.window_ms != w.window_ms {
        return Err(CheckpointError::WindowSizeMismatch {
            expected: w.window_ms,
            found: snap.window_ms,
        }
        .into());
    }
    let entries = snap
        .entries
        .iter()
        .map(|e| {
            e.acc.validate()?;
            if e.window_start.rem_euclid(w.window_ms) != 0 {
                return Err(CheckpointError::CorruptState(format!(
                    "window_start {} não alinhado a window_ms {}",
                    e.window_start, w.window_ms
                ))
                .into());
            }
            Ok((
                serde_json::from_value::<K>(e.key.clone())?,
                e.window_start,
                WindowAcc::from(e.acc.clone()),
            ))
        })
        .collect::<crate::error::Result<Vec<_>>>()?;
    w.import_state(entries);
    if let Some(wm) = snap.watermark {
        w.watermark.advance(wm);
    }
    Ok(())
}

/// Captura o estado de um `SlidingWindow` (janelas abertas **e** retidas por
/// allowed lateness, com a flag `fired`) + watermark.
pub fn capture_sliding_state<K>(w: &SlidingWindow<K>) -> crate::error::Result<SlidingStateSnapshot>
where
    K: Eq + Hash + Clone + Serialize,
{
    let mut entries = w
        .export_full_state()
        .into_iter()
        .map(|(k, window_start, acc, fired)| {
            Ok(SlidingEntry {
                key: serde_json::to_value(&k)?,
                window_start,
                acc: AccSnapshot::from(&acc),
                fired,
            })
        })
        .collect::<crate::error::Result<Vec<_>>>()?;
    entries.sort_by_cached_key(|e| (e.window_start, e.key.to_string()));
    Ok(SlidingStateSnapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        size_ms: w.size_ms,
        slide_ms: w.slide_ms,
        watermark: w.watermark.current(),
        entries,
    })
}

/// Restaura o estado sliding em `w` (substitui o estado atual).
///
/// Erros tipados: [`CheckpointError::FormatVersion`],
/// [`CheckpointError::WindowSizeMismatch`], [`CheckpointError::SlideMismatch`]
/// e [`CheckpointError::CorruptState`] (início de janela desalinhado do slide).
/// Nada é alterado em caso de erro.
pub fn restore_sliding_state<K>(
    w: &mut SlidingWindow<K>,
    snap: &SlidingStateSnapshot,
) -> crate::error::Result<()>
where
    K: Eq + Hash + Clone + DeserializeOwned,
{
    check_version(snap.format_version)?;
    if snap.size_ms != w.size_ms {
        return Err(CheckpointError::WindowSizeMismatch {
            expected: w.size_ms,
            found: snap.size_ms,
        }
        .into());
    }
    if snap.slide_ms != w.slide_ms {
        return Err(CheckpointError::SlideMismatch {
            expected: w.slide_ms,
            found: snap.slide_ms,
        }
        .into());
    }
    let entries = snap
        .entries
        .iter()
        .map(|e| {
            e.acc.validate()?;
            if e.window_start.rem_euclid(w.slide_ms) != 0 {
                return Err(CheckpointError::CorruptState(format!(
                    "window_start {} não alinhado ao slide {}",
                    e.window_start, w.slide_ms
                ))
                .into());
            }
            Ok((
                serde_json::from_value::<K>(e.key.clone())?,
                e.window_start,
                WindowAcc::from(e.acc.clone()),
                e.fired,
            ))
        })
        .collect::<crate::error::Result<Vec<_>>>()?;
    w.import_full_state(entries);
    if let Some(wm) = snap.watermark {
        w.watermark.advance(wm);
    }
    Ok(())
}

/// Captura as sessões de um `SessionWindow` (abertas e retidas) + watermark.
pub fn capture_session_state<K>(w: &SessionWindow<K>) -> crate::error::Result<SessionStateSnapshot>
where
    K: Eq + Hash + Clone + Serialize,
{
    let mut entries = w
        .export_full_state()
        .into_iter()
        .map(|(k, start, max_event, acc, fired)| {
            Ok(SessionEntry {
                key: serde_json::to_value(&k)?,
                start,
                max_event,
                acc: AccSnapshot::from(&acc),
                fired,
            })
        })
        .collect::<crate::error::Result<Vec<_>>>()?;
    entries.sort_by_cached_key(|e| (e.start, e.key.to_string()));
    Ok(SessionStateSnapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        gap_ms: w.gap_ms,
        watermark: w.watermark.current(),
        entries,
    })
}

/// Restaura as sessões em `w` (substitui o estado atual; sessões que se
/// tocam são re-mergeadas).
///
/// Erros tipados: [`CheckpointError::FormatVersion`],
/// [`CheckpointError::GapMismatch`] e [`CheckpointError::CorruptState`]
/// (`start > max_event`). Nada é alterado em caso de erro.
pub fn restore_session_state<K>(
    w: &mut SessionWindow<K>,
    snap: &SessionStateSnapshot,
) -> crate::error::Result<()>
where
    K: Eq + Hash + Clone + DeserializeOwned,
{
    check_version(snap.format_version)?;
    if snap.gap_ms != w.gap_ms {
        return Err(CheckpointError::GapMismatch {
            expected: w.gap_ms,
            found: snap.gap_ms,
        }
        .into());
    }
    let entries = snap
        .entries
        .iter()
        .map(|e| {
            e.acc.validate()?;
            if e.start > e.max_event {
                return Err(CheckpointError::CorruptState(format!(
                    "sessão com start {} > max_event {}",
                    e.start, e.max_event
                ))
                .into());
            }
            Ok((
                serde_json::from_value::<K>(e.key.clone())?,
                e.start,
                e.max_event,
                WindowAcc::from(e.acc.clone()),
                e.fired,
            ))
        })
        .collect::<crate::error::Result<Vec<_>>>()?;
    w.import_full_state(entries);
    if let Some(wm) = snap.watermark {
        w.watermark.advance(wm);
    }
    Ok(())
}

/// Conjunto de estados de operadores capturados numa mesma barreira.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StateBundle {
    pub window_state: Option<WindowStateSnapshot<serde_json::Value>>,
    pub sliding_state: Option<SlidingStateSnapshot>,
    pub session_state: Option<SessionStateSnapshot>,
    pub operator_states: HashMap<String, serde_json::Value>,
}

impl StateBundle {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adiciona o estado de um `TumblingWindow`.
    pub fn tumbling<K>(mut self, w: &TumblingWindow<K>) -> crate::error::Result<Self>
    where
        K: Eq + Hash + Clone + Serialize,
    {
        self.window_state = Some(capture_window_state(w)?);
        Ok(self)
    }

    /// Adiciona o estado de um `SlidingWindow`.
    pub fn sliding<K>(mut self, w: &SlidingWindow<K>) -> crate::error::Result<Self>
    where
        K: Eq + Hash + Clone + Serialize,
    {
        self.sliding_state = Some(capture_sliding_state(w)?);
        Ok(self)
    }

    /// Adiciona o estado de um `SessionWindow`.
    pub fn session<K>(mut self, w: &SessionWindow<K>) -> crate::error::Result<Self>
    where
        K: Eq + Hash + Clone + Serialize,
    {
        self.session_state = Some(capture_session_state(w)?);
        Ok(self)
    }

    /// Registra o snapshot serializável de um operador adicional (SABA, IntervalJoin, CoGroup, AsyncIo).
    pub fn with_operator_state<T: Serialize>(
        mut self,
        name: impl Into<String>,
        state: &T,
    ) -> crate::error::Result<Self> {
        self.operator_states
            .insert(name.into(), serde_json::to_value(state)?);
        Ok(self)
    }

    /// Total de entradas de estado (janelas/sessões/operadores) no bundle.
    pub fn entries(&self) -> usize {
        self.window_state.as_ref().map_or(0, |s| s.entries.len())
            + self.sliding_state.as_ref().map_or(0, |s| s.entries.len())
            + self.session_state.as_ref().map_or(0, |s| s.entries.len())
            + self.operator_states.len()
    }

    pub fn is_empty(&self) -> bool {
        self.window_state.is_none()
            && self.sliding_state.is_none()
            && self.session_state.is_none()
            && self.operator_states.is_empty()
    }
}

/// Restaura as posições de um snapshot em `store`.
///
/// O checkpoint é a fonte da verdade: se `store` já estiver **à frente** do
/// checkpoint numa partição, retomar dali pularia records que não estão no
/// estado restaurado; nesse caso falha com [`CheckpointError::OffsetsAhead`]
/// sem alterar nada (use um offsets store novo/limpo para o restore).
pub fn restore_offsets(
    store: &mut OffsetStore,
    snap: &CheckpointSnapshot,
) -> crate::error::Result<()> {
    let mut parts: Vec<(u32, u64)> = snap
        .committed_offsets
        .iter()
        .map(|(p, o)| (*p, *o))
        .collect();
    parts.sort_unstable();
    for &(partition, checkpoint) in &parts {
        if let Some(cur) = store.committed(partition) {
            if cur > checkpoint {
                return Err(CheckpointError::OffsetsAhead {
                    partition,
                    store: cur,
                    checkpoint,
                }
                .into());
            }
        }
    }
    for (p, o) in parts {
        store.commit(Offset::new(p, o))?;
    }
    Ok(())
}

/// Coordenador de checkpoints: ids estritamente crescentes por execução.
///
/// Retém em `snapshots` apenas os últimos [`MAX_RETAINED_SNAPSHOTS`]
/// (os anteriores ficam no disco, se houver `checkpoint_dir`).
#[derive(Debug, Default)]
pub struct CheckpointCoordinator {
    next_id: u64,
    last_completed: Option<u64>,
    pub snapshots: Vec<CheckpointSnapshot>,
}

impl CheckpointCoordinator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Continua a numeração após um checkpoint restaurado (`last_id`), para
    /// que novos snapshots não sobrescrevam nem fiquem "atrás" do restaurado.
    pub fn resume_after(&mut self, last_id: u64) {
        self.next_id = self.next_id.max(last_id.saturating_add(1));
        self.last_completed = Some(self.last_completed.map_or(last_id, |l| l.max(last_id)));
    }

    /// Id do último checkpoint completado (ou restaurado).
    pub fn last_completed_id(&self) -> Option<u64> {
        self.last_completed
    }

    /// Falha com [`CheckpointError::OutOfOrderCheckpoint`] se `checkpoint_id`
    /// não for maior que o último checkpoint completado (barreira atrasada
    /// ou duplicada).
    pub fn ensure_newer(&self, checkpoint_id: u64) -> crate::error::Result<()> {
        match self.last_completed {
            Some(last) if checkpoint_id <= last => Err(CheckpointError::OutOfOrderCheckpoint {
                last,
                got: checkpoint_id,
            }
            .into()),
            _ => Ok(()),
        }
    }

    pub fn trigger(&mut self, timestamp_ms: i64) -> CheckpointBarrier {
        let id = self.next_id;
        self.next_id += 1;
        CheckpointBarrier {
            checkpoint_id: id,
            timestamp_ms,
        }
    }

    fn record(&mut self, snap: CheckpointSnapshot) -> CheckpointSnapshot {
        let id = snap.barrier.checkpoint_id;
        self.next_id = self.next_id.max(id.saturating_add(1));
        self.last_completed = Some(self.last_completed.map_or(id, |l| l.max(id)));
        if self.snapshots.len() >= MAX_RETAINED_SNAPSHOTS {
            let excess = self.snapshots.len() + 1 - MAX_RETAINED_SNAPSHOTS;
            self.snapshots.drain(..excess);
        }
        self.snapshots.push(snap.clone());
        snap
    }

    pub fn complete(
        &mut self,
        barrier: CheckpointBarrier,
        offsets: &OffsetStore,
        keyed_state_size: usize,
    ) -> CheckpointSnapshot {
        self.record(CheckpointSnapshot {
            barrier,
            committed_offsets: offsets.snapshot(),
            keyed_state_size,
            note: "offsets-only (stub: sem keyed state; use complete_with_state)".into(),
            window_state: None,
            sliding_state: None,
            session_state: None,
            operator_states: HashMap::new(),
        })
    }

    /// Completa o checkpoint capturando offsets + keyed window state tumbling.
    pub fn complete_with_state<K>(
        &mut self,
        barrier: CheckpointBarrier,
        offsets: &OffsetStore,
        window: &TumblingWindow<K>,
    ) -> crate::error::Result<CheckpointSnapshot>
    where
        K: Eq + Hash + Clone + Serialize,
    {
        let bundle = StateBundle::new().tumbling(window)?;
        Ok(self.complete_with_bundle(barrier, offsets, bundle))
    }

    /// Completa o checkpoint com offsets + um [`StateBundle`] já capturado
    /// (tumbling, sliding e/ou session).
    pub fn complete_with_bundle(
        &mut self,
        barrier: CheckpointBarrier,
        offsets: &OffsetStore,
        bundle: StateBundle,
    ) -> CheckpointSnapshot {
        let kinds: Vec<&str> = [
            bundle.window_state.as_ref().map(|_| "tumbling"),
            bundle.sliding_state.as_ref().map(|_| "sliding"),
            bundle.session_state.as_ref().map(|_| "session"),
        ]
        .into_iter()
        .flatten()
        .collect();
        let note = if kinds.is_empty() {
            "offsets (sem keyed state)".to_string()
        } else if kinds == ["tumbling"] {
            "offsets + keyed window state".to_string()
        } else {
            format!("offsets + keyed window state ({})", kinds.join(", "))
        };
        self.record(CheckpointSnapshot {
            barrier,
            committed_offsets: offsets.snapshot(),
            keyed_state_size: bundle.entries(),
            note,
            window_state: bundle.window_state,
            sliding_state: bundle.sliding_state,
            session_state: bundle.session_state,
            operator_states: bundle.operator_states,
        })
    }

    pub fn last(&self) -> Option<&CheckpointSnapshot> {
        self.snapshots.last()
    }
}

/// Grava `chk-<id>.json` em `dir` de forma atômica: escreve um temporário,
/// faz `fsync`, renomeia (um leitor nunca vê arquivo parcial) e, onde o SO
/// permite, faz `fsync` do diretório para tornar o rename durável.
pub fn write_snapshot(dir: &Path, snap: &CheckpointSnapshot) -> crate::error::Result<PathBuf> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join(format!("chk-{}.json", snap.barrier.checkpoint_id));
    let tmp = path.with_extension("json.tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec_pretty(snap)?)?;
        f.sync_all()?;
    }
    if let Err(e) = std::fs::rename(&tmp, &path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    sync_dir(dir);
    Ok(path)
}

/// `fsync` best-effort do diretório (no Windows abrir um diretório como
/// arquivo falha; ali o rename via `MoveFileExW` já é o ponto de commit).
pub(crate) fn sync_dir(dir: &Path) {
    if let Ok(d) = std::fs::File::open(dir) {
        let _ = d.sync_all();
    }
}

/// Lê um snapshot gravado por [`write_snapshot`] (recusa arquivos maiores
/// que [`MAX_SNAPSHOT_BYTES`] com [`CheckpointError::SnapshotTooLarge`]).
pub fn read_snapshot(path: &Path) -> crate::error::Result<CheckpointSnapshot> {
    let bytes = std::fs::metadata(path)?.len();
    if bytes > MAX_SNAPSHOT_BYTES {
        return Err(CheckpointError::SnapshotTooLarge {
            bytes,
            max: MAX_SNAPSHOT_BYTES,
        }
        .into());
    }
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

/// Lista `(id, caminho)` dos `chk-<id>.json` de `dir`, do maior id ao menor.
pub fn list_snapshots(dir: &Path) -> crate::error::Result<Vec<(u64, PathBuf)>> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir)? {
        let p = e?.path();
        let id = p.file_name().and_then(|n| n.to_str()).and_then(|n| {
            n.strip_prefix("chk-")?
                .strip_suffix(".json")?
                .parse::<u64>()
                .ok()
        });
        if let Some(id) = id {
            out.push((id, p));
        }
    }
    out.sort_by_key(|a| std::cmp::Reverse(a.0));
    Ok(out)
}

/// Removes snapshots older than the newest retained recovery checkpoints.
///
/// The newest `MAX_RETAINED_SNAPSHOTS` files are preserved, including a corrupt
/// newest file so that recovery can still fall back to an older valid snapshot.
pub fn prune_snapshots(dir: &Path) -> crate::error::Result<usize> {
    let snapshots = list_snapshots(dir)?;
    let mut removed = 0;
    for (_, path) in snapshots.into_iter().skip(MAX_RETAINED_SNAPSHOTS) {
        std::fs::remove_file(path)?;
        removed += 1;
    }
    if removed > 0 {
        sync_dir(dir);
    }
    Ok(removed)
}

/// Snapshot legível de maior id em `dir`: percorre os ids em ordem
/// decrescente e **pula** arquivos ilegíveis/corrompidos (com aviso), de modo
/// que um snapshot danificado não impede o restore do anterior.
pub fn latest_valid_snapshot(
    dir: &Path,
) -> crate::error::Result<Option<(PathBuf, CheckpointSnapshot)>> {
    for (id, path) in list_snapshots(dir)? {
        match read_snapshot(&path) {
            Ok(snap) if snap.barrier.checkpoint_id == id => return Ok(Some((path, snap))),
            Ok(snap) => log_skipped(
                &path,
                &format!("id interno {} diverge do nome", snap.barrier.checkpoint_id),
            ),
            Err(e) => log_skipped(&path, &e),
        }
    }
    Ok(None)
}

fn log_skipped(_path: &Path, _reason: &dyn std::fmt::Display) {
    tracing::warn!(path = %_path.display(), reason = %_reason, "snapshot ignorado no restore");
}

/// Localiza o snapshot `chk-<id>.json` de maior id em `dir`
/// (temporários `*.json.tmp` de escritas interrompidas são ignorados).
/// Não valida o conteúdo; para restore use [`latest_valid_snapshot`].
pub fn latest_snapshot(dir: &Path) -> crate::error::Result<Option<PathBuf>> {
    Ok(list_snapshots(dir)?.into_iter().next().map(|(_, p)| p))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operator::AggregateFn;
    use crate::types::Record;

    #[test]
    fn barrier_ids_and_stub() {
        let mut c = CheckpointCoordinator::new();
        let b = c.trigger(1);
        let store = OffsetStore::in_memory();
        let snap = c.complete(b, &store, 2);
        assert_eq!(snap.barrier.checkpoint_id, 0);
        assert!(snap.window_state.is_none());
        assert_eq!(snap.state_kind(), None);
    }

    #[test]
    fn write_snapshot_file() {
        let d = tempfile::tempdir().unwrap();
        let mut c = CheckpointCoordinator::new();
        let b = c.trigger(5);
        let snap = c.complete(b, &OffsetStore::in_memory(), 0);
        let p = write_snapshot(d.path(), &snap).unwrap();
        assert!(!p.with_extension("json.tmp").exists());
        let back: CheckpointSnapshot =
            serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap();
        assert_eq!(back.barrier.timestamp_ms, 5);
    }

    #[test]
    fn old_snapshot_without_new_fields_still_parses() {
        let json = r#"{"barrier":{"checkpoint_id":3,"timestamp_ms":1},
            "committed_offsets":{"0":4},"keyed_state_size":0,"note":"old"}"#;
        let snap: CheckpointSnapshot = serde_json::from_str(json).unwrap();
        assert!(snap.window_state.is_none());
        assert!(snap.sliding_state.is_none() && snap.session_state.is_none());
        assert_eq!(snap.committed_offsets.get(&0), Some(&4));
    }

    #[test]
    fn resume_after_and_out_of_order_barriers() {
        let mut c = CheckpointCoordinator::new();
        c.resume_after(7);
        assert_eq!(c.trigger(0).checkpoint_id, 8);
        let err = c.ensure_newer(7).unwrap_err();
        assert_eq!(
            checkpoint_error(&err),
            Some(&CheckpointError::OutOfOrderCheckpoint { last: 7, got: 7 })
        );
        assert!(c.ensure_newer(8).is_ok());
    }

    #[test]
    fn sliding_capture_restore_roundtrip_keeps_fired_windows() {
        let mut w = SlidingWindow::new(1000, 500, AggregateFn::Sum).with_lateness(500, 0);
        let rec = Record::new("k".to_string(), 3i64, -200, Offset::new(0, 0));
        let _ = w.on_record_no_auto_wm(&rec);
        // t=-200 ∈ [-1000, 0) e [-500, 500); wm=499 dispara as duas e purga a
        // primeira (max_ts -1 + lateness 500 <= 499); [-500, 500) fica retida.
        assert_eq!(w.on_watermark(499).len(), 2);
        let snap = capture_sliding_state(&w).unwrap();
        assert_eq!(snap.entries.len(), 1);
        assert!(snap.entries[0].fired);
        let mut r = SlidingWindow::<String>::new(1000, 500, AggregateFn::Sum).with_lateness(500, 0);
        restore_sliding_state(&mut r, &snap).unwrap();
        assert_eq!(r.watermark.current(), Some(499));
        assert_eq!(r.retained_windows(), 1);
        assert_eq!(r.open_windows(), 0);
    }

    #[test]
    fn coordinator_retains_bounded_snapshots() {
        let mut c = CheckpointCoordinator::new();
        let store = OffsetStore::in_memory();
        for i in 0..(MAX_RETAINED_SNAPSHOTS as i64 + 5) {
            let b = c.trigger(i);
            c.complete(b, &store, 0);
        }
        assert_eq!(c.snapshots.len(), MAX_RETAINED_SNAPSHOTS);
        assert_eq!(
            c.last().unwrap().barrier.checkpoint_id,
            MAX_RETAINED_SNAPSHOTS as u64 + 4
        );
    }

    #[test]
    fn latest_valid_snapshot_skips_corrupt_newest() {
        let d = tempfile::tempdir().unwrap();
        let mut c = CheckpointCoordinator::new();
        let b = c.trigger(1);
        let snap = c.complete(b, &OffsetStore::in_memory(), 0);
        write_snapshot(d.path(), &snap).unwrap();
        std::fs::write(d.path().join("chk-9.json"), b"{ truncado").unwrap();
        let newest = latest_snapshot(d.path()).unwrap().unwrap();
        assert!(newest.ends_with("chk-9.json"));
        let (path, back) = latest_valid_snapshot(d.path()).unwrap().unwrap();
        assert!(path.ends_with("chk-0.json"));
        assert_eq!(back.barrier.checkpoint_id, 0);
    }

    #[test]
    fn prune_snapshots_keeps_the_newest_recovery_points() {
        let d = tempfile::tempdir().unwrap();
        let mut c = CheckpointCoordinator::new();
        let store = OffsetStore::in_memory();
        for id in 0..(MAX_RETAINED_SNAPSHOTS as u64 + 3) {
            let barrier = c.trigger(id as i64);
            let snapshot = c.complete(barrier, &store, 0);
            write_snapshot(d.path(), &snapshot).unwrap();
        }

        assert_eq!(prune_snapshots(d.path()).unwrap(), 3);
        let snapshots = list_snapshots(d.path()).unwrap();
        assert_eq!(snapshots.len(), MAX_RETAINED_SNAPSHOTS);
        assert_eq!(
            snapshots.first().unwrap().0,
            MAX_RETAINED_SNAPSHOTS as u64 + 2
        );
        assert_eq!(snapshots.last().unwrap().0, 3);
    }

    #[test]
    fn restore_offsets_rejects_store_ahead_of_checkpoint() {
        let mut c = CheckpointCoordinator::new();
        let mut at_chk = OffsetStore::in_memory();
        at_chk.commit(Offset::new(0, 3)).unwrap();
        let b = c.trigger(0);
        let snap = c.complete(b, &at_chk, 0);
        let mut ahead = OffsetStore::in_memory();
        ahead.commit(Offset::new(0, 9)).unwrap();
        let err = restore_offsets(&mut ahead, &snap).unwrap_err();
        assert_eq!(
            checkpoint_error(&err),
            Some(&CheckpointError::OffsetsAhead {
                partition: 0,
                store: 9,
                checkpoint: 3
            })
        );
        assert_eq!(ahead.committed(0), Some(9));
    }

    #[test]
    fn restore_rejects_negative_counts() {
        let mut w = TumblingWindow::<String>::new(1000, AggregateFn::Count);
        let rec = Record::new("k".to_string(), 1i64, 10, Offset::new(0, 0));
        let _ = w.on_record_no_auto_wm(&rec);
        let mut snap = capture_window_state(&w).unwrap();
        snap.entries[0].acc.count = -1;
        let mut r = TumblingWindow::<String>::new(1000, AggregateFn::Count);
        let err = restore_window_state(&mut r, &snap).unwrap_err();
        assert!(matches!(
            checkpoint_error(&err),
            Some(CheckpointError::CorruptState(_))
        ));
        assert_eq!(r.state_size(), 0);
    }

    #[test]
    fn session_restore_rejects_wrong_gap_without_mutating() {
        let mut w = SessionWindow::new(500, AggregateFn::Count);
        let rec = Record::new("k".to_string(), 1i64, 10, Offset::new(0, 0));
        let _ = w.on_record_no_auto_wm(&rec);
        let snap = capture_session_state(&w).unwrap();
        let mut other = SessionWindow::<String>::new(300, AggregateFn::Count);
        let err = restore_session_state(&mut other, &snap).unwrap_err();
        assert_eq!(
            checkpoint_error(&err),
            Some(&CheckpointError::GapMismatch {
                expected: 300,
                found: 500
            })
        );
        assert_eq!(other.open_sessions(), 0);
    }
}
