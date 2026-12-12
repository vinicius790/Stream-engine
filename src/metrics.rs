//! Contadores de métricas do pipeline (thread-safe, lock-free).
//!
//! Este módulo implementa contadores atômicos de alta performance utilizando
//! `AtomicU64` com ordenação de memória `Ordering::Relaxed`, ideal para pipelines
//! de streaming de alta taxa de transferência sem contenção desnecessária de cache.
//!
//! Não utiliza labels dinâmicos de alta cardinalidade, preservando performance constante O(1).
//! Todos os incrementos são **saturantes** (nunca dão a volta em `u64::MAX`).

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Estrutura thread-safe de coleta de métricas em tempo de execução.
///
/// Todas as métricas utilizam `AtomicU64` com `Ordering::Relaxed` para garantir
/// atualizações de baixíssima sobrecarga em múltiplos threads / operadores.
#[derive(Debug, Default)]
pub struct Metrics {
    // Métricas obrigatórias da especificação (Parte XV)
    pub records_in: AtomicU64,
    pub records_filtered: AtomicU64,
    pub late_records_dropped: AtomicU64,
    pub late_records_accepted: AtomicU64,
    pub windows_closed: AtomicU64,
    pub late_firings: AtomicU64,
    pub checkpoints_started: AtomicU64,
    pub checkpoints_completed: AtomicU64,
    pub checkpoints_aborted: AtomicU64,
    pub offset_commits: AtomicU64,

    // Telemetria complementar e retrocompatibilidade
    pub late: AtomicU64,
    pub checkpoints: AtomicU64,
    pub sink_writes: AtomicU64,
    /// Soma acumulada do tempo gasto em checkpoints (ms).
    pub checkpoint_ms: AtomicU64,
}

/// Incremento atômico saturante (`fetch_add` daria a volta em `u64::MAX`).
#[inline]
fn bump(counter: &AtomicU64, n: u64) {
    if n == 0 {
        return;
    }
    // Laço CAS explícito (portável entre versões do toolchain).
    let mut cur = counter.load(Ordering::Relaxed);
    loop {
        match counter.compare_exchange_weak(
            cur,
            cur.saturating_add(n),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return,
            Err(actual) => cur = actual,
        }
    }
}

/// Converte uma duração em milissegundos sem truncar silenciosamente (satura).
#[inline]
fn millis(d: std::time::Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Snapshot imutável dos contadores de métricas em um instante no tempo.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MetricsSnapshot {
    pub records_in: u64,
    pub records_filtered: u64,
    pub late_records_dropped: u64,
    pub late_records_accepted: u64,
    pub windows_closed: u64,
    pub late_firings: u64,
    pub checkpoints_started: u64,
    pub checkpoints_completed: u64,
    pub checkpoints_aborted: u64,
    pub offset_commits: u64,

    // Retrocompatibilidade
    pub late: u64,
    pub checkpoints: u64,
    pub sink_writes: u64,
    pub checkpoint_ms: u64,
}

impl Metrics {
    /// Cria um conjunto de contadores zerados.
    pub fn new() -> Self {
        Self::default()
    }

    /// Soma `n` records de entrada.
    #[inline]
    pub fn inc_records_in(&self, n: u64) {
        bump(&self.records_in, n);
    }

    /// Soma `n` records filtrados.
    #[inline]
    pub fn inc_records_filtered(&self, n: u64) {
        bump(&self.records_filtered, n);
    }

    /// Soma `n` descartes por atraso (também no contador legado `late`).
    #[inline]
    pub fn inc_late_records_dropped(&self, n: u64) {
        bump(&self.late_records_dropped, n);
        bump(&self.late, n);
    }

    /// Soma `n` atrasados aceitos (dentro de `allowed_lateness`).
    #[inline]
    pub fn inc_late_records_accepted(&self, n: u64) {
        bump(&self.late_records_accepted, n);
    }

    /// Soma `n` janelas fechadas.
    #[inline]
    pub fn inc_windows_closed(&self, n: u64) {
        bump(&self.windows_closed, n);
    }

    /// Soma `n` re-emissões por late update.
    #[inline]
    pub fn inc_late_firings(&self, n: u64) {
        bump(&self.late_firings, n);
    }

    /// Soma `n` checkpoints iniciados.
    #[inline]
    pub fn inc_checkpoints_started(&self, n: u64) {
        bump(&self.checkpoints_started, n);
    }

    /// Soma `n` checkpoints concluídos (também no contador legado `checkpoints`).
    #[inline]
    pub fn inc_checkpoints_completed(&self, n: u64) {
        bump(&self.checkpoints_completed, n);
        bump(&self.checkpoints, n);
    }

    /// Soma `n` checkpoints abortados.
    #[inline]
    pub fn inc_checkpoints_aborted(&self, n: u64) {
        bump(&self.checkpoints_aborted, n);
    }

    /// Soma `n` commits de offset.
    #[inline]
    pub fn inc_offset_commits(&self, n: u64) {
        bump(&self.offset_commits, n);
    }

    /// Soma `n` escritas no sink.
    #[inline]
    pub fn inc_sink_writes(&self, n: u64) {
        bump(&self.sink_writes, n);
    }

    /// Incrementa descartes por atraso (retrocompatibilidade com `inc_late`).
    #[inline]
    pub fn inc_late(&self, n: u64) {
        self.inc_late_records_dropped(n);
    }

    /// Registra duração de checkpoint em milissegundos e contabiliza a conclusão.
    #[inline]
    pub fn record_checkpoint_ms(&self, ms: u64) {
        bump(&self.checkpoint_ms, ms);
        bump(&self.checkpoints, 1);
        bump(&self.checkpoints_completed, 1);
    }

    /// Executa `f` medindo a duração como um checkpoint completo.
    pub fn time_checkpoint<T>(&self, f: impl FnOnce() -> T) -> T {
        self.inc_checkpoints_started(1);
        let t = Instant::now();
        let out = f();
        self.record_checkpoint_ms(millis(t.elapsed()));
        out
    }

    /// Executa `f` medindo a duração e contabilizando sucesso ou aborto baseado em `Result`.
    pub fn time_checkpoint_result<T, E>(&self, f: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        self.inc_checkpoints_started(1);
        let t = Instant::now();
        match f() {
            Ok(out) => {
                self.record_checkpoint_ms(millis(t.elapsed()));
                Ok(out)
            }
            Err(err) => {
                self.inc_checkpoints_aborted(1);
                Err(err)
            }
        }
    }

    /// Captura um snapshot atômico (leitura relaxada de cada contador) das métricas atuais.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        MetricsSnapshot {
            records_in: g(&self.records_in),
            records_filtered: g(&self.records_filtered),
            late_records_dropped: g(&self.late_records_dropped),
            late_records_accepted: g(&self.late_records_accepted),
            windows_closed: g(&self.windows_closed),
            late_firings: g(&self.late_firings),
            checkpoints_started: g(&self.checkpoints_started),
            checkpoints_completed: g(&self.checkpoints_completed),
            checkpoints_aborted: g(&self.checkpoints_aborted),
            offset_commits: g(&self.offset_commits),
            late: g(&self.late),
            checkpoints: g(&self.checkpoints),
            sink_writes: g(&self.sink_writes),
            checkpoint_ms: g(&self.checkpoint_ms),
        }
    }

    /// Absorve os contadores de um `RunStats` + nº de escritas no sink.
    ///
    /// Checkpoints concluídos no run também contam como iniciados (antes o resumo podia
    /// mostrar `started < completed`).
    pub fn absorb_run(&self, run: &crate::pipeline::RunStats, sink_writes: u64) {
        self.inc_records_in(run.records_in);
        self.inc_records_filtered(run.records_filtered);
        self.inc_late_records_dropped(run.late_dropped);
        self.inc_late_records_accepted(run.late_accepted);
        self.inc_windows_closed(run.windows_closed);
        self.inc_late_firings(run.late_firings);
        self.inc_checkpoints_started(run.checkpoints);
        self.inc_checkpoints_completed(run.checkpoints);
        self.inc_offset_commits(run.offset_commits);
        self.inc_sink_writes(sink_writes);
    }

    /// Reseta todos os contadores atômicos para 0.
    pub fn reset(&self) {
        let s = |a: &AtomicU64| a.store(0, Ordering::Relaxed);
        s(&self.records_in);
        s(&self.records_filtered);
        s(&self.late_records_dropped);
        s(&self.late_records_accepted);
        s(&self.windows_closed);
        s(&self.late_firings);
        s(&self.checkpoints_started);
        s(&self.checkpoints_completed);
        s(&self.checkpoints_aborted);
        s(&self.offset_commits);
        s(&self.late);
        s(&self.checkpoints);
        s(&self.sink_writes);
        s(&self.checkpoint_ms);
    }
}

impl MetricsSnapshot {
    /// Resumo em linha única ideal para logs compactos e status de CLI.
    pub fn summary(&self) -> String {
        format!(
            "records_in={} filtered={} late_dropped={} late_accepted={} windows_closed={} late_firings={} checkpoints={}/{}/{} (started/ok/err) commits={}",
            self.records_in,
            self.records_filtered,
            self.late_records_dropped,
            self.late_records_accepted,
            self.windows_closed,
            self.late_firings,
            self.checkpoints_started,
            self.checkpoints_completed,
            self.checkpoints_aborted,
            self.offset_commits
        )
    }

    /// Duração média por checkpoint completado (em milissegundos).
    pub fn avg_checkpoint_ms(&self) -> f64 {
        if self.checkpoints_completed > 0 {
            self.checkpoint_ms as f64 / self.checkpoints_completed as f64
        } else if self.checkpoints > 0 {
            self.checkpoint_ms as f64 / self.checkpoints as f64
        } else {
            0.0
        }
    }

    /// Taxa de descarte de registros por atraso (0.0 a 1.0).
    pub fn drop_rate(&self) -> f64 {
        if self.records_in > 0 {
            self.late_records_dropped as f64 / self.records_in as f64
        } else {
            0.0
        }
    }
}

impl fmt::Display for MetricsSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Pipeline Metrics Snapshot:")?;
        writeln!(f, "  Records:")?;
        writeln!(f, "    In:               {}", self.records_in)?;
        writeln!(f, "    Filtered:         {}", self.records_filtered)?;
        writeln!(f, "    Late Dropped:     {}", self.late_records_dropped)?;
        writeln!(f, "    Late Accepted:    {}", self.late_records_accepted)?;
        writeln!(f, "  Windows:")?;
        writeln!(f, "    Closed:           {}", self.windows_closed)?;
        writeln!(f, "    Late Firings:     {}", self.late_firings)?;
        writeln!(f, "  Checkpoints:")?;
        writeln!(f, "    Started:          {}", self.checkpoints_started)?;
        writeln!(f, "    Completed:        {}", self.checkpoints_completed)?;
        writeln!(f, "    Aborted:          {}", self.checkpoints_aborted)?;
        writeln!(f, "    Duration Total:   {} ms", self.checkpoint_ms)?;
        writeln!(
            f,
            "    Duration Avg:     {:.2} ms",
            self.avg_checkpoint_ms()
        )?;
        writeln!(f, "  Offsets:")?;
        writeln!(f, "    Commits:          {}", self.offset_commits)?;
        writeln!(f, "  Sink:")?;
        write!(f, "    Writes:           {}", self.sink_writes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn test_counters_basic() {
        let m = Metrics::new();
        m.inc_records_in(3);
        m.inc_late(1);
        m.inc_windows_closed(2);
        m.inc_sink_writes(2);
        let v = m.time_checkpoint(|| 7);
        assert_eq!(v, 7);
        let s = m.snapshot();
        assert_eq!(
            (
                s.records_in,
                s.late,
                s.windows_closed,
                s.sink_writes,
                s.checkpoints
            ),
            (3, 1, 2, 2, 1)
        );
        assert_eq!(s.late_records_dropped, 1);
        assert_eq!(s.checkpoints_started, 1);
        assert_eq!(s.checkpoints_completed, 1);
    }

    #[test]
    fn test_all_specification_metrics() {
        let m = Metrics::new();
        m.inc_records_in(100);
        m.inc_records_filtered(15);
        m.inc_late_records_dropped(5);
        m.inc_late_records_accepted(10);
        m.inc_windows_closed(8);
        m.inc_late_firings(2);
        m.inc_checkpoints_started(3);
        m.inc_checkpoints_completed(2);
        m.inc_checkpoints_aborted(1);
        m.inc_offset_commits(7);

        let snap = m.snapshot();
        assert_eq!(snap.records_in, 100);
        assert_eq!(snap.records_filtered, 15);
        assert_eq!(snap.late_records_dropped, 5);
        assert_eq!(snap.late_records_accepted, 10);
        assert_eq!(snap.windows_closed, 8);
        assert_eq!(snap.late_firings, 2);
        assert_eq!(snap.checkpoints_started, 3);
        assert_eq!(snap.checkpoints_completed, 2);
        assert_eq!(snap.checkpoints_aborted, 1);
        assert_eq!(snap.offset_commits, 7);

        assert!((snap.drop_rate() - 0.05).abs() < 1e-6);

        m.reset();
        let empty = m.snapshot();
        assert_eq!(empty, MetricsSnapshot::default());
    }

    #[test]
    fn test_time_checkpoint_result() {
        let m = Metrics::new();

        let ok_res: Result<i32, &str> = m.time_checkpoint_result(|| Ok(42));
        assert_eq!(ok_res, Ok(42));
        let err_res: Result<i32, &str> = m.time_checkpoint_result(|| Err("checkpoint failure"));
        assert_eq!(err_res, Err("checkpoint failure"));

        let snap = m.snapshot();
        assert_eq!(snap.checkpoints_started, 2);
        assert_eq!(snap.checkpoints_completed, 1);
        assert_eq!(snap.checkpoints_aborted, 1);
    }

    #[test]
    fn test_display_and_summary() {
        let m = Metrics::new();
        m.inc_records_in(10);
        m.inc_records_filtered(2);
        m.inc_late_records_dropped(1);
        m.inc_late_records_accepted(3);
        m.inc_windows_closed(4);
        m.inc_late_firings(1);
        m.inc_checkpoints_started(2);
        m.inc_checkpoints_completed(2);
        m.inc_offset_commits(5);
        m.inc_sink_writes(6);

        let snap = m.snapshot();
        let summary = snap.summary();
        assert!(summary.contains("records_in=10"));
        assert!(summary.contains("filtered=2"));
        assert!(summary.contains("late_dropped=1"));
        assert!(summary.contains("checkpoints=2/2/0"));

        let displayed = format!("{}", snap);
        assert!(displayed.contains("Pipeline Metrics Snapshot:"));
        assert!(displayed.contains("In:               10"));
        assert!(displayed.contains("Commits:          5"));
        assert!(displayed.contains("Writes:           6"));
    }

    #[test]
    fn test_absorb_run() {
        let m = Metrics::new();
        let run = crate::pipeline::RunStats {
            records_in: 50,
            records_filtered: 10,
            windows_closed: 5,
            late_dropped: 2,
            checkpoints: 3,
            late_accepted: 4,
            offset_commits: 6,
            records_expanded: 50,
            late_firings: 1,
        };

        m.absorb_run(&run, 8);
        let snap = m.snapshot();
        assert_eq!(snap.records_in, 50);
        assert_eq!(snap.records_filtered, 10);
        assert_eq!(snap.late_records_dropped, 2);
        assert_eq!(snap.late_records_accepted, 4);
        assert_eq!(snap.windows_closed, 5);
        assert_eq!(snap.late_firings, 1);
        assert_eq!(snap.checkpoints_completed, 3);
        assert_eq!(snap.checkpoints_started, 3, "concluído implica iniciado");
        assert!(snap.checkpoints_started >= snap.checkpoints_completed);
        assert_eq!(snap.offset_commits, 6);
        assert_eq!(snap.sink_writes, 8);
    }

    #[test]
    fn counters_saturate_instead_of_wrapping() {
        let m = Metrics::new();
        m.records_in.store(u64::MAX - 1, Ordering::Relaxed);
        m.inc_records_in(10);
        assert_eq!(m.snapshot().records_in, u64::MAX);
        m.inc_late_records_dropped(u64::MAX);
        m.inc_late_records_dropped(1);
        let s = m.snapshot();
        assert_eq!((s.late_records_dropped, s.late), (u64::MAX, u64::MAX));
        assert_eq!(millis(std::time::Duration::from_secs(u64::MAX)), u64::MAX);
    }

    #[test]
    fn test_concurrent_increments() {
        let m = Arc::new(Metrics::new());
        let mut handles = Vec::new();

        for _ in 0..8 {
            let m_clone = Arc::clone(&m);
            handles.push(thread::spawn(move || {
                for _ in 0..1000 {
                    m_clone.inc_records_in(1);
                    m_clone.inc_late_records_dropped(1);
                    m_clone.inc_windows_closed(1);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let snap = m.snapshot();
        assert_eq!(snap.records_in, 8000);
        assert_eq!(snap.late_records_dropped, 8000);
        assert_eq!(snap.windows_closed, 8000);
        assert_eq!(snap.late, 8000);
    }
}
