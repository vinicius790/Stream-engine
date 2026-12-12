//! Runner do pipeline com at-least-once, watermark e checkpoints com keyed window state.

use crate::checkpoint::{
    CheckpointCoordinator, CheckpointError, SessionStateSnapshot, SlidingStateSnapshot,
    StateBundle, WindowStateSnapshot,
};
use crate::error::Result;
use crate::offset::OffsetStore;
use crate::operator::{AggregateFn, SessionWindow, SlidingWindow, TumblingWindow, ValueAsI64};
use crate::sink::Sink;
use crate::source::Source;
use crate::types::{Offset, Record, StreamElement, WindowResult};
use serde::{de::DeserializeOwned, Serialize};
use std::hash::Hash;
use std::path::PathBuf;
use tracing::{debug, info};

/// Tipo de janela do pipeline.
///
/// `PipelineConfig::window_ms` é o **tamanho** para `Tumbling`/`Sliding`
/// (ignorado em `Session`, que só usa o gap).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WindowKind {
    #[default]
    Tumbling,
    /// Janelas de `window_ms` a cada `slide_ms` (`0 < slide_ms`).
    Sliding { slide_ms: i64 },
    /// Sessões por inatividade de `gap_ms`.
    Session { gap_ms: i64 },
}

impl WindowKind {
    pub fn name(&self) -> &'static str {
        match self {
            WindowKind::Tumbling => "tumbling",
            WindowKind::Sliding { .. } => "sliding",
            WindowKind::Session { .. } => "session",
        }
    }
}

impl std::fmt::Display for WindowKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WindowKind::Tumbling => write!(f, "tumbling"),
            WindowKind::Sliding { slide_ms } => write!(f, "sliding(slide_ms={slide_ms})"),
            WindowKind::Session { gap_ms } => write!(f, "session(gap_ms={gap_ms})"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PipelineConfig {
    /// Tipo de janela (default: tumbling).
    pub window: WindowKind,
    pub window_ms: i64,
    pub agg: AggregateFn,
    /// Se true, TumblingWindow avança WM por heurística nos events.
    pub auto_watermark: bool,
    pub allowed_lateness_ms: i64,
    pub out_of_orderness_ms: i64,
    pub checkpoint_every: Option<usize>,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            window: WindowKind::Tumbling,
            window_ms: 1000,
            agg: AggregateFn::Count,
            auto_watermark: false,
            allowed_lateness_ms: 0,
            out_of_orderness_ms: 0,
            checkpoint_every: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct RunStats {
    pub records_in: u64,
    pub records_filtered: u64,
    pub windows_closed: u64,
    pub late_dropped: u64,
    pub checkpoints: u64,
    /// Records aceitos com atraso (dentro de `allowed_lateness`).
    pub late_accepted: u64,
    /// Número de commits de offset feitos (por janela fechada + flush final).
    pub offset_commits: u64,
    /// Records emitidos por `flat_map` (após expansão, antes do filtro).
    pub records_expanded: u64,
    /// Re-emissões por late update (tumbling com allowed lateness > 0).
    pub late_firings: u64,
}

/// Evento descartado por atraso, coletado como side output (estilo Flink `OutputTag`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LateEvent {
    pub offset: crate::types::Offset,
    pub event_time: i64,
    /// Watermark corrente no momento do descarte (se houver).
    pub watermark: Option<i64>,
}

pub struct Pipeline {
    pub config: PipelineConfig,
    pub offsets: OffsetStore,
    pub checkpoints: CheckpointCoordinator,
    pub stats: RunStats,
    /// Diretório opcional para snapshots JSON de checkpoint (didático).
    pub checkpoint_dir: Option<PathBuf>,
    /// Side output de eventos atrasados descartados (ativo via `with_late_side_output`).
    pub late_events: Option<Vec<LateEvent>>,
    /// Keyed window state pendente de restauração (carregado por
    /// `restore_from_checkpoint_dir`); aplicado no início do próximo `execute*`.
    pub pending_window_state: Option<WindowStateSnapshot<serde_json::Value>>,
    /// Estado sliding pendente de restauração (idem).
    pub pending_sliding_state: Option<SlidingStateSnapshot>,
    /// Estado session pendente de restauração (idem).
    pub pending_session_state: Option<SessionStateSnapshot>,
}

impl Pipeline {
    /// Valida a combinação de janela/lateness (chamado no início de `execute*`).
    pub fn validate_config(c: &PipelineConfig) -> Result<()> {
        let bad = |m: String| Err(crate::error::StreamError::Pipeline(m));
        match c.window {
            WindowKind::Tumbling if c.window_ms <= 0 => bad("window_ms deve ser > 0".into()),
            WindowKind::Sliding { slide_ms } if c.window_ms <= 0 || slide_ms <= 0 => {
                bad("sliding: window_ms e slide_ms devem ser > 0".into())
            }
            WindowKind::Sliding { slide_ms } if slide_ms > c.window_ms => bad(format!(
                "sliding: slide_ms ({slide_ms}) > window_ms ({}) deixaria lacunas",
                c.window_ms
            )),
            WindowKind::Sliding { slide_ms }
                if SlidingWindow::<()>::panes(c.window_ms, slide_ms)
                    > SlidingWindow::<()>::MAX_PANES =>
            {
                bad(format!(
                    "sliding: window_ms/slide_ms ({}/{slide_ms}) excede {} janelas por evento",
                    c.window_ms,
                    SlidingWindow::<()>::MAX_PANES
                ))
            }
            WindowKind::Session { gap_ms } if gap_ms <= 0 => {
                bad("session: gap_ms deve ser > 0".into())
            }
            _ if c.allowed_lateness_ms < 0 || c.out_of_orderness_ms < 0 => {
                bad("allowed_lateness / out_of_orderness devem ser >= 0".into())
            }
            _ => Ok(()),
        }
    }

    pub fn run_sliding<SK, SV, S, MapF, FiltF, KeyF, SNK>(
        config: PipelineConfig,
        offsets: OffsetStore,
        source: &mut S,
        map: MapF,
        filter: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<Vec<WindowResult<SK, i64>>>
    where
        SK: std::hash::Hash
            + Eq
            + Clone
            + serde::Serialize
            + for<'de> serde::Deserialize<'de>
            + Send
            + Sync
            + 'static,
        SV: Send + 'static,
        S: crate::source::Source<SK, SV>,
        MapF: Fn(SV) -> i64 + Send + 'static,
        FiltF: Fn(&Record<SK, i64>) -> bool + Send + 'static,
        KeyF: Fn(&SK, &i64) -> SK + Send + 'static,
        SNK: Sink<SK, i64>,
    {
        let slide_ms = match config.window {
            WindowKind::Sliding { slide_ms } => slide_ms,
            _ => (config.window_ms / 2).max(1),
        };
        let mut p = Pipeline::new(
            PipelineConfig {
                window: WindowKind::Sliding { slide_ms },
                ..config
            },
            offsets,
        );
        p.execute(source, map, filter, key_fn, sink)
    }

    /// Executa um pipeline de streaming com janela deslizante de alto desempenho baseada
    /// no algoritmo Two-Stacks SABA com complexidade temporal O(1) amortizada por registro.
    /// Acumula todos os resultados; para fontes long-lived, use
    /// [`Self::run_saba_sliding_to_sink`].
    ///
    /// As janelas são baseadas em contagem, não em event-time. Watermarks e barreiras
    /// de checkpoint da fonte são ignorados; offsets são commitados somente após o
    /// flush final do sink, sem recuperação de estado exactly-once.
    #[allow(clippy::too_many_arguments)]
    pub fn run_saba_sliding<SK, SV, S, MapF, FiltF, KeyF, SNK>(
        window_size: usize,
        slide_size: usize,
        offsets: &mut OffsetStore,
        source: &mut S,
        map: MapF,
        filter: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<Vec<WindowResult<SK, i64>>>
    where
        SK: std::hash::Hash + Eq + Clone + Send + Sync + 'static,
        SV: Send + 'static,
        S: crate::source::Source<SK, SV>,
        MapF: Fn(SV) -> i64 + Send + 'static,
        FiltF: Fn(&Record<SK, i64>) -> bool + Send + 'static,
        KeyF: Fn(&SK, &i64) -> SK + Send + 'static,
        SNK: Sink<SK, i64>,
    {
        Self::run_saba_sliding_inner(
            window_size,
            slide_size,
            offsets,
            source,
            map,
            filter,
            key_fn,
            sink,
            true,
        )
    }

    /// Variante de [`Self::run_saba_sliding`] que não acumula resultados em memória.
    /// Mantém as mesmas limitações de janela por contagem e recuperação.
    #[allow(clippy::too_many_arguments)]
    pub fn run_saba_sliding_to_sink<SK, SV, S, MapF, FiltF, KeyF, SNK>(
        window_size: usize,
        slide_size: usize,
        offsets: &mut OffsetStore,
        source: &mut S,
        map: MapF,
        filter: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<()>
    where
        SK: std::hash::Hash + Eq + Clone + Send + Sync + 'static,
        SV: Send + 'static,
        S: crate::source::Source<SK, SV>,
        MapF: Fn(SV) -> i64 + Send + 'static,
        FiltF: Fn(&Record<SK, i64>) -> bool + Send + 'static,
        KeyF: Fn(&SK, &i64) -> SK + Send + 'static,
        SNK: Sink<SK, i64>,
    {
        Self::run_saba_sliding_inner(
            window_size,
            slide_size,
            offsets,
            source,
            map,
            filter,
            key_fn,
            sink,
            false,
        )
        .map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    fn run_saba_sliding_inner<SK, SV, S, MapF, FiltF, KeyF, SNK>(
        window_size: usize,
        slide_size: usize,
        offsets: &mut OffsetStore,
        source: &mut S,
        map: MapF,
        filter: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
        collect_results: bool,
    ) -> Result<Vec<WindowResult<SK, i64>>>
    where
        SK: std::hash::Hash + Eq + Clone + Send + Sync + 'static,
        SV: Send + 'static,
        S: crate::source::Source<SK, SV>,
        MapF: Fn(SV) -> i64 + Send + 'static,
        FiltF: Fn(&Record<SK, i64>) -> bool + Send + 'static,
        KeyF: Fn(&SK, &i64) -> SK + Send + 'static,
        SNK: Sink<SK, i64>,
    {
        use crate::operator::saba::SabaSlidingWindow;
        let mut saba = SabaSlidingWindow::new(window_size, slide_size, |a: &i64, b: &i64| a + b)?;
        let mut closed_all = Vec::new();
        let mut processed = Vec::new();

        while let Some(el) = source.next_element()? {
            match el {
                StreamElement::Record(raw) => {
                    let Record {
                        key: src_key,
                        value,
                        event_time,
                        offset,
                    } = raw;
                    note_max(&mut processed, offset);
                    let out_value = map(value);
                    let mapped = Record::new(src_key, out_value, event_time, offset);
                    if !filter(&mapped) {
                        continue;
                    }
                    let key = key_fn(&mapped.key, &mapped.value);
                    let rec = Record::new(key, mapped.value, event_time, offset);
                    let fired = saba.on_record(&rec);
                    for w in &fired {
                        sink.invoke(w)?;
                    }
                    if collect_results {
                        closed_all.extend(fired);
                    }
                }
                StreamElement::Watermark(_) => {}
                StreamElement::CheckpointBarrier(_) => {}
            }
        }
        sink.flush()?;
        offsets.commit_max(&processed)?;
        Ok(closed_all)
    }

    pub fn run_session<SK, SV, S, MapF, FiltF, KeyF, SNK>(
        config: PipelineConfig,
        offsets: OffsetStore,
        source: &mut S,
        map: MapF,
        filter: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<Vec<WindowResult<SK, i64>>>
    where
        SK: std::hash::Hash
            + Eq
            + Clone
            + serde::Serialize
            + for<'de> serde::Deserialize<'de>
            + Send
            + Sync
            + 'static,
        SV: Send + 'static,
        S: crate::source::Source<SK, SV>,
        MapF: Fn(SV) -> i64 + Send + 'static,
        FiltF: Fn(&Record<SK, i64>) -> bool + Send + 'static,
        KeyF: Fn(&SK, &i64) -> SK + Send + 'static,
        SNK: Sink<SK, i64>,
    {
        let gap_ms = match config.window {
            WindowKind::Session { gap_ms } => gap_ms,
            _ => config.window_ms.max(1),
        };
        let mut p = Pipeline::new(
            PipelineConfig {
                window: WindowKind::Session { gap_ms },
                ..config
            },
            offsets,
        );
        p.execute(source, map, filter, key_fn, sink)
    }

    pub fn new(config: PipelineConfig, offsets: OffsetStore) -> Self {
        Self {
            config,
            offsets,
            checkpoints: CheckpointCoordinator::new(),
            stats: RunStats::default(),
            checkpoint_dir: None,
            late_events: None,
            pending_window_state: None,
            pending_sliding_state: None,
            pending_session_state: None,
        }
    }

    /// Coleta eventos descartados por atraso em `late_events` em vez de só contá-los.
    ///
    /// A memória cresce com o número de eventos descartados: o chamador deve
    /// drenar `late_events` entre execuções (uso típico: testes/depuração).
    pub fn with_late_side_output(mut self) -> Self {
        self.late_events = Some(Vec::new());
        self
    }

    /// Ativa escrita durável de snapshots em `dir`. Obrigatório para sinks
    /// transacionais gerenciados pela pipeline.
    pub fn with_checkpoint_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.checkpoint_dir = Some(dir.into());
        self
    }

    /// Restaura do snapshot legível mais recente em `dir` (`chk-*.json`; arquivos
    /// corrompidos são pulados): as posições do checkpoint vão para
    /// `self.offsets` imediatamente; o keyed window state (se houver) é
    /// aplicado à janela no início do próximo `execute`/`execute_flat`.
    ///
    /// Retorna o id do checkpoint restaurado, ou `None` se `dir` não tiver snapshots.
    ///
    /// Semântica: o snapshot guarda estado + posições da mesma barreira, então
    /// criar a fonte a partir de `self.offsets` **após** o restore retoma do
    /// record seguinte ao checkpoint sem perder nem contar em dobro (estado
    /// exactly-once). Janelas emitidas entre o checkpoint e o crash são
    /// re-emitidas (sink at-least-once, ou exactly-once com 2PC).
    /// Novos checkpoints continuam a numeração após o id restaurado.
    pub fn restore_from_checkpoint_dir(
        &mut self,
        dir: impl AsRef<std::path::Path>,
    ) -> Result<Option<u64>> {
        let Some((_path, snap)) = crate::checkpoint::latest_valid_snapshot(dir.as_ref())? else {
            return Ok(None);
        };
        crate::checkpoint::restore_offsets(&mut self.offsets, &snap)?;
        self.pending_window_state = snap.window_state;
        self.pending_sliding_state = snap.sliding_state;
        self.pending_session_state = snap.session_state;
        self.checkpoints.resume_after(snap.barrier.checkpoint_id);
        info!(id = snap.barrier.checkpoint_id, path = %_path.display(), "restored from checkpoint");
        Ok(Some(snap.barrier.checkpoint_id))
    }

    /// Completa um checkpoint na barreira `b`: faz `flush` e pre-commit do sink,
    /// persiste o snapshot e então conclui sinks transacionais. Captura o keyed state vivo
    /// da janela (tumbling, sliding ou session) e as **posições processadas**
    /// (`processed`, unidas aos offsets já commitados) — o par consistente
    /// estado + posição de Chandy-Lamport.
    ///
    /// Barreiras com id `<=` ao último checkpoint são rejeitadas
    /// ([`CheckpointError::OutOfOrderCheckpoint`]).
    fn complete_checkpoint<NK, SNK>(
        &mut self,
        b: crate::checkpoint::CheckpointBarrier,
        window: &AnyWindow<NK>,
        sink: &mut SNK,
        processed: &[Offset],
    ) -> Result<()>
    where
        NK: Eq + Hash + Clone + Serialize,
        SNK: Sink<NK, i64>,
    {
        self.checkpoints.ensure_newer(b.checkpoint_id)?;
        let mut positions = OffsetStore::in_memory();
        let committed: Vec<Offset> = self
            .offsets
            .snapshot()
            .into_iter()
            .map(|(p, o)| Offset::new(p, o))
            .collect();
        positions.commit_max(&committed)?;
        positions.commit_max(processed)?;
        let bundle = match window {
            AnyWindow::Tumbling(w) => StateBundle::new().tumbling(w)?,
            AnyWindow::Sliding(w) => StateBundle::new().sliding(w)?,
            AnyWindow::Session(w) => StateBundle::new().session(w)?,
        };
        sink.flush()?;
        if let Err(error) = sink.on_checkpoint(b.checkpoint_id) {
            return match sink.on_checkpoint_aborted(b.checkpoint_id) {
                Ok(()) => Err(error),
                Err(abort_error) => Err(crate::error::StreamError::Pipeline(format!(
                    "checkpoint {} falhou no pre-commit ({error}); abort também falhou ({abort_error})",
                    b.checkpoint_id
                ))),
            };
        }
        let snap = self.checkpoints.complete_with_bundle(b, &positions, bundle);
        if let Some(dir) = &self.checkpoint_dir {
            let _path = match crate::checkpoint::write_snapshot(dir, &snap) {
                Ok(path) => path,
                Err(error) => {
                    return match sink.on_checkpoint_aborted(snap.barrier.checkpoint_id) {
                        Ok(()) => Err(error),
                        Err(abort_error) => Err(crate::error::StreamError::Pipeline(format!(
                            "checkpoint {} não pôde ser persistido ({error}); abort também falhou ({abort_error})",
                            snap.barrier.checkpoint_id
                        ))),
                    };
                }
            };
            debug!(id = snap.barrier.checkpoint_id, entries = snap.keyed_state_size, path = %_path.display(), "checkpoint snapshot written");
        }
        sink.on_checkpoint_complete(snap.barrier.checkpoint_id)?;
        if sink.checkpoint_managed() && !processed.is_empty() {
            self.offsets.commit_max(processed)?;
            self.stats.offset_commits += 1;
        }
        self.stats.checkpoints += 1;
        if let Some(dir) = &self.checkpoint_dir {
            crate::checkpoint::prune_snapshots(dir)?;
        }
        Ok(())
    }

    /// Constrói o operador de janela e aplica estado pendente de restore.
    /// Um snapshot de outro tipo de janela é rejeitado (não convertemos estado
    /// entre tipos de janela).
    fn build_window<NK>(&mut self) -> Result<AnyWindow<NK>>
    where
        NK: Eq + Hash + Clone + DeserializeOwned,
    {
        Self::validate_config(&self.config)?;
        let c = &self.config;
        let (lat, ooo) = (c.allowed_lateness_ms, c.out_of_orderness_ms);
        let (tum, sli, ses) = (
            self.pending_window_state.take(),
            self.pending_sliding_state.take(),
            self.pending_session_state.take(),
        );
        let mismatch = |found: &'static str| -> Result<AnyWindow<NK>> {
            Err(CheckpointError::WindowKindMismatch {
                expected: c.window.name(),
                found,
            }
            .into())
        };
        Ok(match c.window {
            WindowKind::Tumbling => {
                if sli.is_some() {
                    return mismatch("sliding");
                }
                if ses.is_some() {
                    return mismatch("session");
                }
                let mut w = TumblingWindow::new(c.window_ms, c.agg).with_lateness(lat, ooo);
                if let Some(ws) = tum {
                    crate::checkpoint::restore_window_state(&mut w, &ws)?;
                }
                AnyWindow::Tumbling(w)
            }
            WindowKind::Sliding { slide_ms } => {
                if tum.is_some() {
                    return mismatch("tumbling");
                }
                if ses.is_some() {
                    return mismatch("session");
                }
                let mut w =
                    SlidingWindow::new(c.window_ms, slide_ms, c.agg).with_lateness(lat, ooo);
                if let Some(ss) = sli {
                    crate::checkpoint::restore_sliding_state(&mut w, &ss)?;
                }
                AnyWindow::Sliding(w)
            }
            WindowKind::Session { gap_ms } => {
                if tum.is_some() {
                    return mismatch("tumbling");
                }
                if sli.is_some() {
                    return mismatch("sliding");
                }
                let mut w = SessionWindow::new(gap_ms, c.agg).with_lateness(lat, ooo);
                if let Some(ss) = ses {
                    crate::checkpoint::restore_session_state(&mut w, &ss)?;
                }
                AnyWindow::Session(w)
            }
        })
    }

    /// Executa: source → map → filter → keyBy → tumbling window → sink → commit.
    ///
    /// O filtro vê o record **mapeado com a chave original** (antes do rekey);
    /// só os aprovados passam por `key_fn`. Equivale a `execute_flat` com um
    /// `flat_map` que emite exatamente um valor.
    /// Acumula os resultados emitidos; para fontes long-lived, use
    /// [`Self::execute_to_sink`].
    pub fn execute<SK, SV, S, MapF, FiltF, KeyF, SNK, NK, NV>(
        &mut self,
        source: &mut S,
        map_fn: MapF,
        filter_fn: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<Vec<WindowResult<NK, i64>>>
    where
        S: Source<SK, SV>,
        SK: Clone,
        MapF: Fn(SV) -> NV,
        FiltF: Fn(&Record<SK, NV>) -> bool,
        KeyF: Fn(&SK, &NV) -> NK,
        NK: Eq + Hash + Clone + Serialize + DeserializeOwned,
        NV: ValueAsI64,
        SNK: Sink<NK, i64>,
    {
        self.execute_flat(
            source,
            |v| std::iter::once(map_fn(v)),
            filter_fn,
            key_fn,
            sink,
        )
    }

    /// Variante de [`Self::execute`] que envia os resultados apenas ao sink,
    /// sem mantê-los todos em memória. Indicada para fontes long-lived.
    pub fn execute_to_sink<SK, SV, S, MapF, FiltF, KeyF, SNK, NK, NV>(
        &mut self,
        source: &mut S,
        map_fn: MapF,
        filter_fn: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<()>
    where
        S: Source<SK, SV>,
        SK: Clone,
        MapF: Fn(SV) -> NV,
        FiltF: Fn(&Record<SK, NV>) -> bool,
        KeyF: Fn(&SK, &NV) -> NK,
        NK: Eq + Hash + Clone + Serialize + DeserializeOwned,
        NV: ValueAsI64,
        SNK: Sink<NK, i64>,
    {
        self.execute_flat_inner(
            source,
            |v| std::iter::once(map_fn(v)),
            filter_fn,
            key_fn,
            sink,
            false,
        )
        .map(|_| ())
    }

    /// Executa: source → flat_map → filter → keyBy → tumbling window → sink → commit.
    ///
    /// Cada valor produzido por `flat_fn` herda key/event_time/offset do record de
    /// origem. Ordem preservada: flat_map (map) → filter → keyBy.
    ///
    /// # Checkpoints
    /// A cada `checkpoint_every` records (ou numa `StreamElement::CheckpointBarrier`)
    /// o snapshot captura estado + posições processadas da mesma barreira
    /// (ver `restore_from_checkpoint_dir`). Para sinks transacionais, os
    /// offsets só são commitados depois do snapshot e da transação.
    ///
    /// # Commit de offsets (at-least-once)
    /// 1. **Por janela fechada**: após emitir janelas (watermark), faz `sink.flush()`
    ///    e — *somente se não restar nenhuma janela aberta* — commita o máximo de
    ///    todos os offsets vistos. Commitar o `max_offset` de uma janela isolada
    ///    enquanto outras seguem abertas poderia pular records ainda não
    ///    materializados num restart, violando at-least-once; por isso o commit
    ///    intermediário é condicionado a estado vazio.
    /// 2. **Flush final**: após `close_all()` + `sink.flush()`, commita a união dos
    ///    offsets das janelas emitidas e de todos os records vistos (inclusive
    ///    filtrados/late), pois todos foram materializados ou descartados de vez.
    ///
    /// Acumula todos os resultados; para fontes long-lived, use
    /// [`Self::execute_flat_to_sink`].
    pub fn execute_flat<SK, SV, S, FlatF, I, FiltF, KeyF, SNK, NK, NV>(
        &mut self,
        source: &mut S,
        flat_fn: FlatF,
        filter_fn: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<Vec<WindowResult<NK, i64>>>
    where
        S: Source<SK, SV>,
        SK: Clone,
        FlatF: Fn(SV) -> I,
        I: IntoIterator<Item = NV>,
        FiltF: Fn(&Record<SK, NV>) -> bool,
        KeyF: Fn(&SK, &NV) -> NK,
        NK: Eq + Hash + Clone + Serialize + DeserializeOwned,
        NV: ValueAsI64,
        SNK: Sink<NK, i64>,
    {
        self.execute_flat_inner(source, flat_fn, filter_fn, key_fn, sink, true)
    }

    /// Variante de [`Self::execute_flat`] que não acumula resultados em memória.
    pub fn execute_flat_to_sink<SK, SV, S, FlatF, I, FiltF, KeyF, SNK, NK, NV>(
        &mut self,
        source: &mut S,
        flat_fn: FlatF,
        filter_fn: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<()>
    where
        S: Source<SK, SV>,
        SK: Clone,
        FlatF: Fn(SV) -> I,
        I: IntoIterator<Item = NV>,
        FiltF: Fn(&Record<SK, NV>) -> bool,
        KeyF: Fn(&SK, &NV) -> NK,
        NK: Eq + Hash + Clone + Serialize + DeserializeOwned,
        NV: ValueAsI64,
        SNK: Sink<NK, i64>,
    {
        self.execute_flat_inner(source, flat_fn, filter_fn, key_fn, sink, false)
            .map(|_| ())
    }

    fn execute_flat_inner<SK, SV, S, FlatF, I, FiltF, KeyF, SNK, NK, NV>(
        &mut self,
        source: &mut S,
        flat_fn: FlatF,
        filter_fn: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
        collect_results: bool,
    ) -> Result<Vec<WindowResult<NK, i64>>>
    where
        S: Source<SK, SV>,
        SK: Clone,
        FlatF: Fn(SV) -> I,
        I: IntoIterator<Item = NV>,
        FiltF: Fn(&Record<SK, NV>) -> bool,
        KeyF: Fn(&SK, &NV) -> NK,
        NK: Eq + Hash + Clone + Serialize + DeserializeOwned,
        NV: ValueAsI64,
        SNK: Sink<NK, i64>,
    {
        if sink.checkpoint_managed() && self.checkpoint_dir.is_none() {
            return Err(crate::error::StreamError::Pipeline(
                "sink transacional exige with_checkpoint_dir para commits recuperáveis".into(),
            ));
        }
        let execution: Result<Vec<WindowResult<NK, i64>>> = (|| {
            let mut window: AnyWindow<NK> = self.build_window()?;
            // Mantido vazio quando a execução envia resultados somente ao sink.
            let mut closed_all = Vec::new();
            // Offsets a commitar, compactados para o máximo por partição.
            let mut pending_offsets: Vec<Offset> = Vec::new();
            // Posições já processadas (máximo por partição), para os checkpoints.
            let mut processed: Vec<Offset> = Vec::new();

            while let Some(el) = source.next_element()? {
                match el {
                    StreamElement::Record(raw) => {
                        self.stats.records_in += 1;
                        if self.stats.records_in % 1000 == 0 {
                            debug!(records_in = self.stats.records_in, "progress");
                        }
                        let Record {
                            key: src_key,
                            value,
                            event_time,
                            offset,
                        } = raw;
                        for out_value in flat_fn(value) {
                            self.stats.records_expanded += 1;
                            let mapped =
                                Record::new(src_key.clone(), out_value, event_time, offset);
                            if !filter_fn(&mapped) {
                                self.stats.records_filtered += 1;
                                continue;
                            }
                            let key = key_fn(&mapped.key, &mapped.value);
                            let rec = Record::new(key, mapped.value, event_time, offset);
                            let dropped_before = window.watermark().late_dropped;
                            let closed = if self.config.auto_watermark {
                                window.on_record(&rec)
                            } else {
                                window.on_record_no_auto_wm(&rec)
                            };
                            if window.watermark().late_dropped > dropped_before {
                                if let Some(side) = self.late_events.as_mut() {
                                    side.push(LateEvent {
                                        offset,
                                        event_time,
                                        watermark: window.watermark().current(),
                                    });
                                }
                            }
                            self.emit_and_commit(
                                closed,
                                &window,
                                sink,
                                &mut closed_all,
                                &mut pending_offsets,
                                collect_results,
                            )?;
                        }

                        // Só após todas as expansões: um commit intermediário no meio do
                        // flat_map não pode cobrir saídas ainda não ingeridas.
                        note_max(&mut pending_offsets, offset);
                        note_max(&mut processed, offset);

                        if let Some(every) = self.config.checkpoint_every {
                            if every > 0 && self.stats.records_in % (every as u64) == 0 {
                                let b = self.checkpoints.trigger(event_time);
                                self.complete_checkpoint(b, &window, sink, &processed)?;
                                if sink.checkpoint_managed() {
                                    processed.clear();
                                    pending_offsets.clear();
                                }
                            }
                        }
                    }
                    StreamElement::Watermark(wm) => {
                        debug!(watermark = wm, "watermark");
                        let closed = window.on_watermark(wm);
                        self.emit_and_commit(
                            closed,
                            &window,
                            sink,
                            &mut closed_all,
                            &mut pending_offsets,
                            collect_results,
                        )?;
                    }
                    StreamElement::CheckpointBarrier(id) => {
                        let b = crate::checkpoint::CheckpointBarrier {
                            checkpoint_id: id,
                            timestamp_ms: window.watermark().current().unwrap_or(0),
                        };
                        self.complete_checkpoint(b, &window, sink, &processed)?;
                        if sink.checkpoint_managed() {
                            processed.clear();
                            pending_offsets.clear();
                        }
                    }
                }
            }

            // A transação final também precisa de checkpoint durável para decidir
            // entre commit e replay após uma falha.
            let closed = window.close_all();
            self.emit(
                closed,
                sink,
                &mut closed_all,
                &mut pending_offsets,
                collect_results,
            )?;
            if sink.checkpoint_managed() {
                let b = self
                    .checkpoints
                    .trigger(window.watermark().current().unwrap_or(0));
                self.complete_checkpoint(b, &window, sink, &processed)?;
                processed.clear();
                pending_offsets.clear();
            } else {
                sink.flush()?;
                for o in window.seen_offsets() {
                    note_max(&mut pending_offsets, *o);
                }
                self.commit_pending(&mut pending_offsets)?;
            }

            self.stats.late_dropped = window.watermark().late_dropped;
            self.stats.late_accepted = window.watermark().late_accepted;
            self.stats.late_firings = window.late_firings();
            Ok(closed_all)
        })();

        match execution {
            Ok(closed_all) => {
                info!(
                    records_in = self.stats.records_in,
                    filtered = self.stats.records_filtered,
                    windows = self.stats.windows_closed,
                    late_dropped = self.stats.late_dropped,
                    offset_commits = self.stats.offset_commits,
                    "pipeline done"
                );
                Ok(closed_all)
            }
            Err(error) => {
                if sink.checkpoint_managed() {
                    if let Err(abort_error) = sink.on_pipeline_failure() {
                        return Err(crate::error::StreamError::Pipeline(format!(
                            "pipeline falhou ({error}); abort da transação aberta também falhou ({abort_error})"
                        )));
                    }
                }
                Err(error)
            }
        }
    }

    /// Emite janelas fechadas; se alguma fechou e nenhuma janela ficou aberta,
    /// faz flush do sink e commita (commit por janela, ver `execute_flat`).
    fn emit_and_commit<NK, SNK: Sink<NK, i64>>(
        &mut self,
        closed: Vec<WindowResult<NK, i64>>,
        window: &AnyWindow<NK>,
        sink: &mut SNK,
        closed_all: &mut Vec<WindowResult<NK, i64>>,
        pending: &mut Vec<crate::types::Offset>,
        collect_results: bool,
    ) -> Result<()>
    where
        NK: Eq + Hash + Clone,
    {
        if closed.is_empty() {
            return Ok(());
        }
        self.emit(closed, sink, closed_all, pending, collect_results)?;
        if window.open_windows() == 0 {
            sink.flush()?;
            if !sink.checkpoint_managed() {
                self.commit_pending(pending)?;
            }
        }
        Ok(())
    }

    fn commit_pending(&mut self, pending: &mut Vec<crate::types::Offset>) -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        self.offsets.commit_max(pending)?;
        pending.clear();
        self.stats.offset_commits += 1;
        info!(committed = ?self.offsets.snapshot(), "offsets committed");
        Ok(())
    }

    fn emit<NK, SNK: Sink<NK, i64>>(
        &mut self,
        closed: Vec<WindowResult<NK, i64>>,
        sink: &mut SNK,
        closed_all: &mut Vec<WindowResult<NK, i64>>,
        pending: &mut Vec<crate::types::Offset>,
        collect_results: bool,
    ) -> Result<()> {
        for wr in closed {
            sink.invoke(&wr)?;
            note_max(pending, wr.max_offset);
            self.stats.windows_closed += 1;
            if collect_results {
                closed_all.push(wr);
            }
        }
        Ok(())
    }
}

/// Registra `offset` mantendo apenas o máximo por partição (memória O(partições)).
fn note_max(acc: &mut Vec<Offset>, offset: Offset) {
    match acc.iter_mut().find(|o| o.partition == offset.partition) {
        Some(o) => o.offset = o.offset.max(offset.offset),
        None => acc.push(offset),
    }
}

/// Despacho estático sobre os três operadores de janela event-time.
pub(crate) enum AnyWindow<K> {
    Tumbling(TumblingWindow<K>),
    Sliding(SlidingWindow<K>),
    Session(SessionWindow<K>),
}

impl<K: Eq + Hash + Clone> AnyWindow<K> {
    fn on_record<V: ValueAsI64>(&mut self, r: &Record<K, V>) -> Vec<WindowResult<K, i64>> {
        match self {
            AnyWindow::Tumbling(w) => w.on_record(r),
            AnyWindow::Sliding(w) => w.on_record(r),
            AnyWindow::Session(w) => w.on_record(r),
        }
    }
    fn on_record_no_auto_wm<V: ValueAsI64>(
        &mut self,
        r: &Record<K, V>,
    ) -> Vec<WindowResult<K, i64>> {
        match self {
            AnyWindow::Tumbling(w) => w.on_record_no_auto_wm(r),
            AnyWindow::Sliding(w) => w.on_record_no_auto_wm(r),
            AnyWindow::Session(w) => w.on_record_no_auto_wm(r),
        }
    }
    fn on_watermark(&mut self, wm: i64) -> Vec<WindowResult<K, i64>> {
        match self {
            AnyWindow::Tumbling(w) => w.on_watermark(wm),
            AnyWindow::Sliding(w) => w.on_watermark(wm),
            AnyWindow::Session(w) => w.on_watermark(wm),
        }
    }
    fn close_all(&mut self) -> Vec<WindowResult<K, i64>> {
        match self {
            AnyWindow::Tumbling(w) => w.close_all(),
            AnyWindow::Sliding(w) => w.close_all(),
            AnyWindow::Session(w) => w.close_all(),
        }
    }
    /// Janelas com resultado ainda não materializado.
    fn open_windows(&self) -> usize {
        match self {
            AnyWindow::Tumbling(w) => w.open_windows(),
            AnyWindow::Sliding(w) => w.open_windows(),
            AnyWindow::Session(w) => w.open_sessions(),
        }
    }
    fn watermark(&self) -> &crate::watermark::WatermarkTracker {
        match self {
            AnyWindow::Tumbling(w) => &w.watermark,
            AnyWindow::Sliding(w) => &w.watermark,
            AnyWindow::Session(w) => &w.watermark,
        }
    }
    fn seen_offsets(&self) -> &[crate::types::Offset] {
        match self {
            AnyWindow::Tumbling(w) => w.seen_offsets(),
            AnyWindow::Sliding(w) => w.seen_offsets(),
            AnyWindow::Session(w) => w.seen_offsets(),
        }
    }
    fn late_firings(&self) -> u64 {
        match self {
            AnyWindow::Tumbling(w) => w.late_firings,
            _ => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::MemorySink;
    use crate::source::{InMemoryTopic, MemorySource, TopicMessage};

    fn topic() -> InMemoryTopic {
        let t = InMemoryTopic::new("t", 1);
        for (k, ts) in [("a", 10), ("b", 20), ("a", 30)] {
            t.publish(TopicMessage::new(k, "x", ts)).unwrap();
        }
        t
    }

    #[test]
    fn execute_to_sink_does_not_accumulate_results() {
        let store = OffsetStore::in_memory();
        let mut source = MemorySource::new(topic(), &store);
        let mut sink = MemorySink::new();
        let mut pipeline = Pipeline::new(PipelineConfig::default(), store);

        pipeline
            .execute_to_sink(
                &mut source,
                |value| value,
                |_| true,
                |key, _| key.clone(),
                &mut sink,
            )
            .unwrap();

        assert_eq!(pipeline.stats.windows_closed as usize, sink.results.len());
        assert!(!sink.results.is_empty());
    }

    #[test]
    fn run_saba_sliding_to_sink_does_not_accumulate_results() {
        let mut offsets = OffsetStore::in_memory();
        let mut source = MemorySource::new(topic(), &offsets);
        let mut sink = MemorySink::new();

        Pipeline::run_saba_sliding_to_sink(
            2,
            1,
            &mut offsets,
            &mut source,
            |_| 1,
            |_| true,
            |key, _| key.clone(),
            &mut sink,
        )
        .unwrap();

        assert_eq!(sink.results.len(), 1);
        assert_eq!(offsets.committed(0), Some(2));
    }

    #[test]
    fn auto_checkpoint_writes_keyed_window_state() {
        let dir = tempfile::tempdir().unwrap();
        let store = OffsetStore::in_memory();
        let mut source = MemorySource::new(topic(), &store);
        let mut sink = MemorySink::new();
        let mut p = Pipeline::new(
            PipelineConfig {
                checkpoint_every: Some(3),
                ..Default::default()
            },
            store,
        )
        .with_checkpoint_dir(dir.path());
        p.execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)
            .unwrap();
        assert_eq!(p.stats.checkpoints, 1);
        let snap = p.checkpoints.last().unwrap();
        assert!(!snap.note.contains("stub"));
        let ws = snap.window_state.as_ref().expect("window state");
        assert_eq!(ws.entries.len(), 2); // keys a,b na janela [0,1000)
        assert_eq!(snap.keyed_state_size, 2);
        let path = crate::checkpoint::latest_snapshot(dir.path())
            .unwrap()
            .unwrap();
        let disk = crate::checkpoint::read_snapshot(&path).unwrap();
        assert_eq!(disk.window_state, snap.window_state);
    }

    #[test]
    fn restore_from_checkpoint_dir_rehydrates_window() {
        let dir = tempfile::tempdir().unwrap();
        let store = OffsetStore::in_memory();
        let mut source = MemorySource::new(topic(), &store);
        let mut sink = MemorySink::new();
        let mut p = Pipeline::new(
            PipelineConfig {
                checkpoint_every: Some(3),
                ..Default::default()
            },
            store,
        )
        .with_checkpoint_dir(dir.path());
        p.execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)
            .unwrap();

        // Novo processo: sem records novos, o estado restaurado deve fechar no flush final.
        let mut p2 = Pipeline::new(PipelineConfig::default(), OffsetStore::in_memory());
        assert_eq!(p2.restore_from_checkpoint_dir(dir.path()).unwrap(), Some(0));
        assert!(p2.pending_window_state.is_some());
        let empty = InMemoryTopic::new("e", 1);
        let mut src2 = MemorySource::new(empty, &p2.offsets);
        let mut sink2 = MemorySink::new();
        let mut out = p2
            .execute(
                &mut src2,
                |v: String| v,
                |_| true,
                |k: &String, _| k.clone(),
                &mut sink2,
            )
            .unwrap();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(out.len(), 2);
        assert_eq!((out[0].key.as_str(), out[0].aggregate), ("a", 2));
        assert_eq!((out[1].key.as_str(), out[1].aggregate), ("b", 1));
        assert!(p2.pending_window_state.is_none());
    }

    #[test]
    fn restore_from_empty_dir_is_none() {
        let dir = tempfile::tempdir().unwrap();
        let mut p = Pipeline::new(PipelineConfig::default(), OffsetStore::in_memory());
        assert_eq!(p.restore_from_checkpoint_dir(dir.path()).unwrap(), None);
    }
}
