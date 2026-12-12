//! Sink transacional **two-phase commit** (estilo Flink
//! `TwoPhaseCommitSinkFunction`) para entrega exactly-once em single-node.
//!
//! Ciclo de vida de uma transação, amarrado aos checkpoints:
//! 1. `begin_transaction` — abre uma transação (arquivo `*.open` privado);
//! 2. `invoke` — records são escritos **só** na transação (invisíveis);
//! 3. `pre_commit` — na barreira do checkpoint `n`: `fsync` + rename para
//!    `*.pending` (durável, ainda invisível);
//! 4. `commit` — quando o checkpoint `n` é **completado** (snapshot gravado):
//!    o conteúdo passa a ser visível em `output.jsonl` por um rename atômico;
//! 5. `abort` — checkpoint falho ou recuperação: a transação é descartada.
//!
//! [`TwoPhaseCommitDriver`] aplica as regras de ordem (ids estritamente
//! crescentes, commit só de checkpoints iniciados) e a recuperação:
//! transações pré-commitadas de checkpoints completados são commitadas, as
//! demais (e arquivos órfãos) abortadas. Com o estado/offsets restaurados do
//! mesmo checkpoint, a saída visível fica exatamente-uma-vez.
//!
//! Layout de [`FileTwoPhaseSink`] em `dir` (um único escritor por diretório):
//! - `.stream-engine-2pc.lock` — lock exclusivo do sistema operacional;
//! - `output.jsonl` — saída commitada (visível);
//! - `_txn/txn-<id>.open` — transação aberta;
//! - `_txn/txn-<id>-chk-<n>.pending` — pré-commitada no checkpoint `n`;
//! - `_txn/txn-<id>-chk-<n>.commit` — marcador de commit em andamento
//!   (contém o tamanho de `output.jsonl` antes do commit, tornando o commit
//!   idempotente: refazê-lo após um crash não duplica linhas);
//! - `_txn/txn-<id>-chk-<n>.done` — transição durável usada enquanto o marcador
//!   de commit é removido após a publicação da saída.

use crate::checkpoint::{sync_dir, CheckpointError};
use crate::error::Result;
use crate::fs_support::{rename_durable, ExclusiveFileLock};
use crate::sink::Sink;
use crate::types::WindowResult;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

/// Estado de uma transação 2PC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    /// Aberta: aceita escritas.
    Open,
    /// Pré-commitada na barreira de um checkpoint (durável, invisível).
    PreCommitted,
    /// Commitada (visível).
    Committed,
    /// Abortada (descartada).
    Aborted,
}

/// Contrato de um sink transacional 2PC.
///
/// `commit` deve ser **idempotente** (pode ser repetido na recuperação) e
/// `abort` não pode ser aplicado a uma transação já commitada.
pub trait TwoPhaseCommitSink {
    /// Handle de transação.
    type Txn;

    /// Abre uma nova transação.
    fn begin_transaction(&mut self) -> Result<Self::Txn>;

    /// Escreve um payload (ex.: uma linha JSON) na transação aberta.
    fn invoke(&mut self, txn: &mut Self::Txn, payload: &[u8]) -> Result<()>;

    /// Esvazia buffers da transação (sem torná-la visível).
    fn flush(&mut self, _txn: &mut Self::Txn) -> Result<()> {
        Ok(())
    }

    /// Fase 1: torna a transação durável e a associa a `checkpoint_id`.
    fn pre_commit(&mut self, txn: &mut Self::Txn, checkpoint_id: u64) -> Result<()>;

    /// Fase 2: torna a transação visível (idempotente).
    fn commit(&mut self, txn: &mut Self::Txn) -> Result<()>;

    /// Descarta a transação (aberta ou pré-commitada).
    fn abort(&mut self, txn: &mut Self::Txn) -> Result<()>;

    /// Recuperação: conclui commits interrompidos por crash. Retorna quantos.
    fn finish_interrupted_commits(&mut self) -> Result<usize> {
        Ok(0)
    }

    /// Recuperação: transações pré-commitadas encontradas no armazenamento,
    /// como `(checkpoint_id, txn)`.
    fn recover_pre_committed(&mut self) -> Result<Vec<(u64, Self::Txn)>> {
        Ok(Vec::new())
    }

    /// Recuperação: remove transações nunca pré-commitadas (órfãs de um
    /// crash). Só deve ser chamado sem transações abertas neste processo.
    fn abort_orphans(&mut self) -> Result<usize> {
        Ok(0)
    }
}

/// Transação de [`FileTwoPhaseSink`].
#[derive(Debug)]
pub struct FileTxn {
    id: u64,
    checkpoint_id: Option<u64>,
    state: TxnState,
    path: PathBuf,
    writer: Option<BufWriter<File>>,
    records: u64,
}

impl FileTxn {
    pub fn id(&self) -> u64 {
        self.id
    }
    /// Checkpoint ao qual a transação foi pré-commitada.
    pub fn checkpoint_id(&self) -> Option<u64> {
        self.checkpoint_id
    }
    pub fn state(&self) -> TxnState {
        self.state
    }
    /// Arquivo atual da transação (`*.open` ou `*.pending`).
    pub fn path(&self) -> &Path {
        &self.path
    }
    /// Payloads escritos nesta transação (0 para transações recuperadas).
    pub fn records(&self) -> u64 {
        self.records
    }

    fn invalid(&self, operation: &'static str) -> CheckpointError {
        CheckpointError::InvalidTransactionState {
            txn_id: self.id,
            state: format!("{:?}", self.state),
            operation,
        }
    }
}

const TXN_DIR: &str = "_txn";
const OUTPUT_FILE: &str = "output.jsonl";

/// Arquivos reconhecidos em `_txn/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxnFile {
    Open { id: u64 },
    Pending { id: u64, chk: u64 },
    Commit { id: u64, chk: u64 },
    Done { id: u64 },
}

impl TxnFile {
    fn parse(name: &str) -> Option<Self> {
        let rest = name.strip_prefix("txn-")?;
        let (stem, ext) = rest.split_once('.')?;
        match (ext, stem.split_once("-chk-")) {
            ("open", None) => Some(TxnFile::Open {
                id: stem.parse().ok()?,
            }),
            ("pending", Some((id, chk))) => Some(TxnFile::Pending {
                id: id.parse().ok()?,
                chk: chk.parse().ok()?,
            }),
            ("commit", Some((id, chk))) => Some(TxnFile::Commit {
                id: id.parse().ok()?,
                chk: chk.parse().ok()?,
            }),
            ("done", Some((id, _))) => Some(TxnFile::Done {
                id: id.parse().ok()?,
            }),
            _ => None,
        }
    }

    fn id(self) -> u64 {
        match self {
            TxnFile::Open { id }
            | TxnFile::Pending { id, .. }
            | TxnFile::Commit { id, .. }
            | TxnFile::Done { id } => id,
        }
    }
}

fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Sink 2PC baseado em arquivos: nada aparece em `output.jsonl` antes do
/// commit; o commit troca o arquivo de saída por rename atômico.
#[derive(Debug)]
pub struct FileTwoPhaseSink {
    dir: PathBuf,
    txn_dir: PathBuf,
    output: PathBuf,
    _lock: ExclusiveFileLock,
    next_txn: u64,
}

impl FileTwoPhaseSink {
    /// Abre (ou cria) o sink em `dir`. Não altera transações existentes:
    /// a limpeza/recuperação é feita por [`TwoPhaseCommitDriver::recover`].
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        let txn_dir = dir.join(TXN_DIR);
        fs::create_dir_all(&txn_dir)?;
        let lock = ExclusiveFileLock::acquire(&dir.join(".stream-engine-2pc.lock"))?;
        let mut sink = Self {
            output: dir.join(OUTPUT_FILE),
            dir,
            txn_dir,
            _lock: lock,
            next_txn: 0,
        };
        sink.next_txn = sink
            .scan()?
            .iter()
            .map(|(f, _)| f.id().saturating_add(1))
            .max()
            .unwrap_or(0);
        Ok(sink)
    }

    /// Arquivo de saída commitada.
    pub fn output_path(&self) -> &Path {
        &self.output
    }

    /// Diretório das transações.
    pub fn txn_dir(&self) -> &Path {
        &self.txn_dir
    }

    fn open_path(&self, id: u64) -> PathBuf {
        self.txn_dir.join(format!("txn-{id:020}.open"))
    }
    fn pending_path(&self, id: u64, chk: u64) -> PathBuf {
        self.txn_dir
            .join(format!("txn-{id:020}-chk-{chk:020}.pending"))
    }
    fn commit_marker_path(&self, id: u64, chk: u64) -> PathBuf {
        self.txn_dir
            .join(format!("txn-{id:020}-chk-{chk:020}.commit"))
    }
    fn output_tmp(&self) -> PathBuf {
        self.dir.join(format!("{OUTPUT_FILE}.tmp"))
    }
    fn done_path(&self, pending: &Path) -> PathBuf {
        pending.with_extension("done")
    }

    /// Arquivos de transação reconhecidos, ordenados por id.
    fn scan(&self) -> Result<Vec<(TxnFile, PathBuf)>> {
        let mut out = Vec::new();
        for e in fs::read_dir(&self.txn_dir)? {
            let path = e?.path();
            if let Some(f) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(TxnFile::parse)
            {
                out.push((f, path));
            }
        }
        out.sort_by_key(|(f, _)| f.id());
        Ok(out)
    }

    fn output_len(&self) -> Result<u64> {
        match fs::metadata(&self.output) {
            Ok(m) => Ok(m.len()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    fn read_commit_base(&self, marker: &Path) -> Result<u64> {
        let raw = fs::read_to_string(marker)?;
        raw.trim().parse::<u64>().map_err(|_| {
            CheckpointError::CorruptState(format!(
                "marcador de commit inválido: {}",
                marker.display()
            ))
            .into()
        })
    }

    /// Materializa um commit decidido: `output = output[..base] + pending`
    /// via temporário + rename; depois remove o marcador e a transição `.done`.
    /// Refazer após um crash em qualquer ponto produz o mesmo resultado.
    fn apply_commit(&self, pending: &Path, marker: &Path, base: u64) -> Result<()> {
        let done = self.done_path(pending);
        if pending.exists() {
            let tmp = self.output_tmp();
            {
                let mut out = BufWriter::new(File::create(&tmp)?);
                if base > 0 {
                    let copied = io::copy(&mut File::open(&self.output)?.take(base), &mut out)?;
                    if copied != base {
                        return Err(CheckpointError::CorruptState(format!(
                            "{} tem {copied} bytes, commit esperava {base}",
                            self.output.display()
                        ))
                        .into());
                    }
                }
                io::copy(&mut File::open(pending)?, &mut out)?;
                out.into_inner().map_err(|e| e.into_error())?.sync_all()?;
            }
            rename_durable(&tmp, &self.output)?;
            sync_dir(&self.dir);
            rename_durable(pending, &done)?;
        }
        remove_if_exists(marker)?;
        sync_dir(&self.txn_dir);
        remove_if_exists(&done)?;
        Ok(())
    }
}

impl TwoPhaseCommitSink for FileTwoPhaseSink {
    type Txn = FileTxn;

    fn begin_transaction(&mut self) -> Result<FileTxn> {
        let id = self.next_txn;
        let path = self.open_path(id);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        self.next_txn = id.saturating_add(1);
        Ok(FileTxn {
            id,
            checkpoint_id: None,
            state: TxnState::Open,
            path,
            writer: Some(BufWriter::new(file)),
            records: 0,
        })
    }

    fn invoke(&mut self, txn: &mut FileTxn, payload: &[u8]) -> Result<()> {
        if txn.state != TxnState::Open {
            return Err(txn.invalid("invoke").into());
        }
        let Some(w) = txn.writer.as_mut() else {
            return Err(txn.invalid("invoke").into());
        };
        w.write_all(payload)?;
        txn.records += 1;
        Ok(())
    }

    fn flush(&mut self, txn: &mut FileTxn) -> Result<()> {
        if let Some(w) = txn.writer.as_mut() {
            w.flush()?;
        }
        Ok(())
    }

    fn pre_commit(&mut self, txn: &mut FileTxn, checkpoint_id: u64) -> Result<()> {
        if txn.state != TxnState::Open {
            return Err(txn.invalid("pre_commit").into());
        }
        if let Some(w) = txn.writer.take() {
            w.into_inner().map_err(|e| e.into_error())?.sync_all()?;
        }
        let pending = self.pending_path(txn.id, checkpoint_id);
        rename_durable(&txn.path, &pending)?;
        sync_dir(&self.txn_dir);
        txn.path = pending;
        txn.checkpoint_id = Some(checkpoint_id);
        txn.state = TxnState::PreCommitted;
        Ok(())
    }

    fn commit(&mut self, txn: &mut FileTxn) -> Result<()> {
        match (txn.state, txn.checkpoint_id) {
            (TxnState::Committed, _) => Ok(()),
            (TxnState::PreCommitted, Some(chk)) => {
                let marker = self.commit_marker_path(txn.id, chk);
                let base = if marker.exists() {
                    self.read_commit_base(&marker)?
                } else {
                    let base = self.output_len()?;
                    // Persistir a decisão impede retries de recalcular o tamanho
                    // base depois que a saída já tiver sido substituída.
                    let marker_tmp = marker.with_extension("commit.tmp");
                    {
                        let mut f = File::create(&marker_tmp)?;
                        f.write_all(base.to_string().as_bytes())?;
                        f.sync_all()?;
                    }
                    rename_durable(&marker_tmp, &marker)?;
                    sync_dir(&self.txn_dir);
                    base
                };
                self.apply_commit(&txn.path, &marker, base)?;
                txn.state = TxnState::Committed;
                Ok(())
            }
            _ => Err(txn.invalid("commit").into()),
        }
    }

    fn abort(&mut self, txn: &mut FileTxn) -> Result<()> {
        match txn.state {
            TxnState::Aborted => Ok(()),
            TxnState::Committed => Err(txn.invalid("abort").into()),
            TxnState::Open | TxnState::PreCommitted => {
                drop(txn.writer.take());
                remove_if_exists(&txn.path)?;
                txn.state = TxnState::Aborted;
                Ok(())
            }
        }
    }

    fn finish_interrupted_commits(&mut self) -> Result<usize> {
        let mut done = 0;
        for (f, marker) in self.scan()? {
            if let TxnFile::Commit { id, chk } = f {
                let base = self.read_commit_base(&marker)?;
                self.apply_commit(&self.pending_path(id, chk), &marker, base)?;
                done += 1;
            }
        }
        Ok(done)
    }

    fn recover_pre_committed(&mut self) -> Result<Vec<(u64, FileTxn)>> {
        Ok(self
            .scan()?
            .into_iter()
            .filter_map(|(f, path)| match f {
                TxnFile::Pending { id, chk } => Some((
                    chk,
                    FileTxn {
                        id,
                        checkpoint_id: Some(chk),
                        state: TxnState::PreCommitted,
                        path,
                        writer: None,
                        records: 0,
                    },
                )),
                _ => None,
            })
            .collect())
    }

    fn abort_orphans(&mut self) -> Result<usize> {
        let mut removed = 0;
        for (f, path) in self.scan()? {
            match f {
                TxnFile::Open { .. } => {
                    remove_if_exists(&path)?;
                    removed += 1;
                }
                TxnFile::Done { .. } => remove_if_exists(&path)?,
                _ => {}
            }
        }
        for e in fs::read_dir(&self.txn_dir)? {
            let path = e?.path();
            if path.extension().is_some_and(|x| x == "tmp") {
                remove_if_exists(&path)?;
            }
        }
        remove_if_exists(&self.output_tmp())?;
        Ok(removed)
    }
}

/// Amarra o ciclo de vida 2PC aos checkpoints.
///
/// - [`Self::on_checkpoint`] (barreira `n`): pré-commita a transação aberta;
///   ids devem ser estritamente crescentes ([`CheckpointError::OutOfOrderCheckpoint`]);
///   se o pré-commit falhar, a transação é abortada e o erro devolvido.
/// - [`Self::on_checkpoint_complete`] (`n` completado): commita, em ordem,
///   todas as transações pré-commitadas com checkpoint `<= n`.
/// - [`Self::on_checkpoint_aborted`]: aborta a transação daquele checkpoint;
///   o chamador deve reprocessar a partir do último checkpoint completado.
/// - [`Self::recover`]: após crash, commita o que pertence a checkpoints
///   completados e aborta o resto (incluindo órfãos).
pub struct TwoPhaseCommitDriver<S: TwoPhaseCommitSink> {
    sink: S,
    current: Option<S::Txn>,
    pending: BTreeMap<u64, S::Txn>,
    last_pre_committed: Option<u64>,
    last_completed: Option<u64>,
}

impl<S: TwoPhaseCommitSink> TwoPhaseCommitDriver<S> {
    pub fn new(sink: S) -> Self {
        Self {
            sink,
            current: None,
            pending: BTreeMap::new(),
            last_pre_committed: None,
            last_completed: None,
        }
    }

    pub fn sink(&self) -> &S {
        &self.sink
    }

    pub fn sink_mut(&mut self) -> &mut S {
        &mut self.sink
    }

    /// Escreve um payload na transação corrente (aberta sob demanda).
    pub fn invoke(&mut self, payload: &[u8]) -> Result<()> {
        if self.current.is_none() {
            self.current = Some(self.sink.begin_transaction()?);
        }
        match self.current.as_mut() {
            Some(txn) => self.sink.invoke(txn, payload),
            None => Ok(()),
        }
    }

    /// Esvazia buffers da transação corrente (continua invisível).
    pub fn flush(&mut self) -> Result<()> {
        match self.current.as_mut() {
            Some(txn) => self.sink.flush(txn),
            None => Ok(()),
        }
    }

    /// Barreira do checkpoint `checkpoint_id`: pré-commit da transação aberta.
    pub fn on_checkpoint(&mut self, checkpoint_id: u64) -> Result<()> {
        if let Some(last) = self.last_pre_committed {
            if checkpoint_id <= last {
                return Err(CheckpointError::OutOfOrderCheckpoint {
                    last,
                    got: checkpoint_id,
                }
                .into());
            }
        }
        if let Some(mut txn) = self.current.take() {
            if let Err(e) = self.sink.pre_commit(&mut txn, checkpoint_id) {
                if let Err(abort_error) = self.sink.abort(&mut txn) {
                    return Err(crate::error::StreamError::Pipeline(format!(
                        "pre-commit do checkpoint {checkpoint_id} falhou ({e}); abort também falhou ({abort_error})"
                    )));
                }
                return Err(e);
            }
            self.pending.insert(checkpoint_id, txn);
        }
        self.last_pre_committed = Some(checkpoint_id);
        Ok(())
    }

    /// Checkpoint `checkpoint_id` completado: commita as transações
    /// pré-commitadas com checkpoint `<=` ele. Retorna quantas.
    ///
    /// Notificação repetida do último checkpoint é idempotente (`Ok(0)`);
    /// uma notificação mais antiga que a última é rejeitada.
    pub fn on_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<usize> {
        match self.last_pre_committed {
            Some(started) if checkpoint_id <= started => {}
            _ => return Err(CheckpointError::UnknownCheckpoint { checkpoint_id }.into()),
        }
        if let Some(last) = self.last_completed {
            if checkpoint_id < last {
                return Err(CheckpointError::OutOfOrderCheckpoint {
                    last,
                    got: checkpoint_id,
                }
                .into());
            }
            if checkpoint_id == last {
                return Ok(0);
            }
        }
        let mut committed = 0;
        while let Some(mut entry) = self.pending.first_entry() {
            if *entry.key() > checkpoint_id {
                break;
            }
            // Em erro a transação permanece pendente (commit é idempotente).
            self.sink.commit(entry.get_mut())?;
            entry.remove();
            committed += 1;
        }
        self.last_completed = Some(checkpoint_id);
        Ok(committed)
    }

    /// Checkpoint `checkpoint_id` falhou: aborta sua transação pré-commitada
    /// e, se a barreira ainda não tinha chegado ao sink, a transação aberta.
    pub fn on_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<usize> {
        let mut aborted = 0;
        if let Some(mut txn) = self.pending.remove(&checkpoint_id) {
            self.sink.abort(&mut txn)?;
            aborted += 1;
        }
        if self.last_pre_committed.is_none_or(|l| checkpoint_id > l) {
            if let Some(mut txn) = self.current.take() {
                self.sink.abort(&mut txn)?;
                aborted += 1;
            }
        }
        Ok(aborted)
    }

    /// Falha do job: aborta a transação aberta e todas as pré-commitadas
    /// ainda não confirmadas. Retorna quantas.
    pub fn abort_all(&mut self) -> Result<usize> {
        let mut aborted = 0;
        if let Some(mut txn) = self.current.take() {
            self.sink.abort(&mut txn)?;
            aborted += 1;
        }
        while let Some((_, mut txn)) = self.pending.pop_first() {
            self.sink.abort(&mut txn)?;
            aborted += 1;
        }
        Ok(aborted)
    }

    /// Aborta apenas a transação aberta. Transações pré-commitadas são
    /// preservadas para recuperação a partir do checkpoint correspondente.
    pub fn abort_current(&mut self) -> Result<bool> {
        if let Some(mut txn) = self.current.take() {
            self.sink.abort(&mut txn)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Recuperação após crash/restart, dado o último checkpoint **completado**
    /// (ex.: id do `chk-*.json` restaurado). Conclui commits interrompidos,
    /// commita pré-commits de checkpoints `<= last_completed`, aborta os demais
    /// e remove transações órfãs. Retorna `(commitadas, abortadas)`.
    ///
    /// Idempotente: chamar de novo não duplica nem perde saída.
    pub fn recover(&mut self, last_completed: Option<u64>) -> Result<(usize, usize)> {
        if let Some(mut txn) = self.current.take() {
            self.sink.abort(&mut txn)?;
        }
        // Os pré-commits em memória também estão no armazenamento.
        self.pending.clear();
        let mut committed = self.sink.finish_interrupted_commits()?;
        let mut aborted = 0;
        let mut recovered = self.sink.recover_pre_committed()?;
        recovered.sort_by_key(|(chk, _)| *chk);
        for (chk, mut txn) in recovered {
            if last_completed.is_some_and(|l| chk <= l) {
                self.sink.commit(&mut txn)?;
                committed += 1;
            } else {
                self.sink.abort(&mut txn)?;
                aborted += 1;
            }
        }
        aborted += self.sink.abort_orphans()?;
        self.last_pre_committed = last_completed;
        self.last_completed = last_completed;
        Ok((committed, aborted))
    }

    /// Checkpoints com transação pré-commitada aguardando conclusão.
    pub fn pending_checkpoints(&self) -> Vec<u64> {
        self.pending.keys().copied().collect()
    }

    pub fn last_completed(&self) -> Option<u64> {
        self.last_completed
    }

    pub fn has_open_transaction(&self) -> bool {
        self.current.is_some()
    }
}

/// Adapta um [`TwoPhaseCommitSink`] ao trait [`Sink`] do pipeline: cada
/// `WindowResult` vira uma linha JSON na transação corrente; a pipeline chama
/// os hooks de checkpoint automaticamente e exige snapshot durável.
pub struct TwoPhaseSinkAdapter<S: TwoPhaseCommitSink = FileTwoPhaseSink> {
    driver: TwoPhaseCommitDriver<S>,
    name: String,
}

impl TwoPhaseSinkAdapter<FileTwoPhaseSink> {
    /// Abre um [`FileTwoPhaseSink`] em `dir` (sem recuperar: chame
    /// [`Self::recover`] após um restart).
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let sink = FileTwoPhaseSink::open(dir.as_ref())?;
        let name = format!("two-phase-sink:{}", dir.as_ref().display());
        Ok(Self::new(sink, name))
    }

    /// Arquivo com a saída commitada.
    pub fn output_path(&self) -> &Path {
        self.driver.sink().output_path()
    }
}

impl<S: TwoPhaseCommitSink> TwoPhaseSinkAdapter<S> {
    pub fn new(sink: S, name: impl Into<String>) -> Self {
        Self {
            driver: TwoPhaseCommitDriver::new(sink),
            name: name.into(),
        }
    }

    /// Barreira: pré-commit (ver [`TwoPhaseCommitDriver::on_checkpoint`]).
    pub fn on_checkpoint(&mut self, checkpoint_id: u64) -> Result<()> {
        self.driver.on_checkpoint(checkpoint_id)
    }

    /// Checkpoint completado: commit (ver [`TwoPhaseCommitDriver::on_checkpoint_complete`]).
    pub fn on_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<usize> {
        self.driver.on_checkpoint_complete(checkpoint_id)
    }

    /// Checkpoint falho: abort (ver [`TwoPhaseCommitDriver::on_checkpoint_aborted`]).
    pub fn on_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<usize> {
        self.driver.on_checkpoint_aborted(checkpoint_id)
    }

    /// Recuperação (ver [`TwoPhaseCommitDriver::recover`]).
    pub fn recover(&mut self, last_completed: Option<u64>) -> Result<(usize, usize)> {
        self.driver.recover(last_completed)
    }

    pub fn driver(&self) -> &TwoPhaseCommitDriver<S> {
        &self.driver
    }

    pub fn driver_mut(&mut self) -> &mut TwoPhaseCommitDriver<S> {
        &mut self.driver
    }
}

impl<K, V, S> Sink<K, V> for TwoPhaseSinkAdapter<S>
where
    K: Serialize,
    V: Serialize,
    S: TwoPhaseCommitSink,
{
    fn invoke(&mut self, result: &WindowResult<K, V>) -> Result<()> {
        let mut line = serde_json::to_vec(result)?;
        line.push(b'\n');
        self.driver.invoke(&line)
    }

    /// Esvazia buffers da transação; **não** a torna visível.
    fn flush(&mut self) -> Result<()> {
        self.driver.flush()
    }

    fn checkpoint_managed(&self) -> bool {
        true
    }

    fn on_checkpoint(&mut self, checkpoint_id: u64) -> Result<()> {
        TwoPhaseSinkAdapter::on_checkpoint(self, checkpoint_id)
    }

    fn on_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<()> {
        TwoPhaseSinkAdapter::on_checkpoint_complete(self, checkpoint_id).map(|_| ())
    }

    fn on_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<()> {
        TwoPhaseSinkAdapter::on_checkpoint_aborted(self, checkpoint_id).map(|_| ())
    }

    fn on_pipeline_failure(&mut self) -> Result<()> {
        self.driver.abort_current().map(|_| ())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::checkpoint_error;

    fn read(p: &Path) -> String {
        fs::read_to_string(p).unwrap_or_default()
    }

    fn driver(dir: &Path) -> TwoPhaseCommitDriver<FileTwoPhaseSink> {
        TwoPhaseCommitDriver::new(FileTwoPhaseSink::open(dir).unwrap())
    }

    #[test]
    fn txn_file_names_roundtrip() {
        let d = tempfile::tempdir().unwrap();
        let s = FileTwoPhaseSink::open(d.path()).unwrap();
        let name = |p: PathBuf| p.file_name().unwrap().to_str().unwrap().to_string();
        assert_eq!(
            TxnFile::parse(&name(s.open_path(3))),
            Some(TxnFile::Open { id: 3 })
        );
        assert_eq!(
            TxnFile::parse(&name(s.pending_path(3, 9))),
            Some(TxnFile::Pending { id: 3, chk: 9 })
        );
        assert_eq!(
            TxnFile::parse(&name(s.commit_marker_path(3, 9))),
            Some(TxnFile::Commit { id: 3, chk: 9 })
        );
        assert_eq!(
            TxnFile::parse("txn-00000000000000000003-chk-00000000000000000009.done"),
            Some(TxnFile::Done { id: 3 })
        );
        assert_eq!(TxnFile::parse("txn-x.open"), None);
        assert_eq!(TxnFile::parse("output.jsonl"), None);
    }

    #[test]
    fn sink_rejects_a_second_writer_for_the_same_directory() {
        let d = tempfile::tempdir().unwrap();
        let first = FileTwoPhaseSink::open(d.path()).unwrap();

        assert!(FileTwoPhaseSink::open(d.path()).is_err());
        drop(first);

        assert!(FileTwoPhaseSink::open(d.path()).is_ok());
    }

    #[test]
    fn visible_only_after_checkpoint_complete() {
        let d = tempfile::tempdir().unwrap();
        let mut drv = driver(d.path());
        drv.invoke(b"a\n").unwrap();
        drv.invoke(b"b\n").unwrap();
        drv.flush().unwrap();
        let out = drv.sink().output_path().to_path_buf();
        assert_eq!(read(&out), "");
        drv.on_checkpoint(1).unwrap();
        assert_eq!(read(&out), "");
        assert_eq!(drv.pending_checkpoints(), vec![1]);
        assert_eq!(drv.on_checkpoint_complete(1).unwrap(), 1);
        assert_eq!(read(&out), "a\nb\n");
        assert_eq!(drv.on_checkpoint_complete(1).unwrap(), 0); // idempotente
        assert_eq!(fs::read_dir(drv.sink().txn_dir()).unwrap().count(), 0);
    }

    #[test]
    fn retry_after_output_replace_reuses_original_commit_base() {
        let d = tempfile::tempdir().unwrap();
        let mut sink = FileTwoPhaseSink::open(d.path()).unwrap();
        let mut txn = sink.begin_transaction().unwrap();
        sink.invoke(&mut txn, b"once\n").unwrap();
        sink.pre_commit(&mut txn, 1).unwrap();

        let marker = sink.commit_marker_path(txn.id, 1);
        fs::write(&marker, b"0").unwrap();
        fs::write(sink.output_path(), b"once\n").unwrap();

        sink.commit(&mut txn).unwrap();
        assert_eq!(read(sink.output_path()), "once\n");
        assert_eq!(fs::read_dir(sink.txn_dir()).unwrap().count(), 0);
    }

    #[test]
    fn recovery_finishes_cleanup_after_pending_was_marked_done() {
        let d = tempfile::tempdir().unwrap();
        {
            let mut sink = FileTwoPhaseSink::open(d.path()).unwrap();
            let mut txn = sink.begin_transaction().unwrap();
            sink.invoke(&mut txn, b"once\n").unwrap();
            sink.pre_commit(&mut txn, 1).unwrap();

            let marker = sink.commit_marker_path(txn.id, 1);
            fs::write(&marker, b"0").unwrap();
            fs::write(sink.output_path(), b"once\n").unwrap();
            fs::rename(&txn.path, sink.done_path(&txn.path)).unwrap();
        }

        let mut drv = driver(d.path());
        assert_eq!(drv.recover(Some(1)).unwrap(), (1, 0));
        assert_eq!(read(drv.sink().output_path()), "once\n");
        assert_eq!(fs::read_dir(drv.sink().txn_dir()).unwrap().count(), 0);
    }

    #[test]
    fn out_of_order_and_unknown_checkpoints_rejected() {
        let d = tempfile::tempdir().unwrap();
        let mut drv = driver(d.path());
        drv.invoke(b"x\n").unwrap();
        drv.on_checkpoint(2).unwrap();
        let err = drv.on_checkpoint(2).unwrap_err();
        assert_eq!(
            checkpoint_error(&err),
            Some(&CheckpointError::OutOfOrderCheckpoint { last: 2, got: 2 })
        );
        let err = drv.on_checkpoint_complete(5).unwrap_err();
        assert_eq!(
            checkpoint_error(&err),
            Some(&CheckpointError::UnknownCheckpoint { checkpoint_id: 5 })
        );
        drv.on_checkpoint(3).unwrap();
        assert_eq!(drv.on_checkpoint_complete(3).unwrap(), 1); // subsume o 2
        let err = drv.on_checkpoint_complete(2).unwrap_err();
        assert!(matches!(
            checkpoint_error(&err),
            Some(CheckpointError::OutOfOrderCheckpoint { last: 3, got: 2 })
        ));
    }

    #[test]
    fn aborted_checkpoint_discards_transaction() {
        let d = tempfile::tempdir().unwrap();
        let mut drv = driver(d.path());
        drv.invoke(b"lost\n").unwrap();
        drv.on_checkpoint(1).unwrap();
        assert_eq!(drv.on_checkpoint_aborted(1).unwrap(), 1);
        drv.invoke(b"kept\n").unwrap();
        drv.on_checkpoint(2).unwrap();
        assert_eq!(drv.on_checkpoint_complete(2).unwrap(), 1);
        assert_eq!(read(drv.sink().output_path()), "kept\n");
        assert_eq!(fs::read_dir(drv.sink().txn_dir()).unwrap().count(), 0);
    }

    #[test]
    fn recover_commits_completed_aborts_rest_and_orphans() {
        let d = tempfile::tempdir().unwrap();
        {
            let mut drv = driver(d.path());
            drv.invoke(b"c1\n").unwrap();
            drv.on_checkpoint(1).unwrap();
            drv.invoke(b"c2\n").unwrap();
            drv.on_checkpoint(2).unwrap();
            drv.invoke(b"open\n").unwrap();
            drv.flush().unwrap();
            // crash: nenhum commit chegou a acontecer
        }
        let mut drv = driver(d.path());
        assert_eq!(read(drv.sink().output_path()), "");
        assert_eq!(drv.recover(Some(1)).unwrap(), (1, 2));
        assert_eq!(read(drv.sink().output_path()), "c1\n");
        assert_eq!(fs::read_dir(drv.sink().txn_dir()).unwrap().count(), 0);
        assert_eq!(drv.recover(Some(1)).unwrap(), (0, 0));
        assert_eq!(read(drv.sink().output_path()), "c1\n");
        // Após recover, o checkpoint seguinte ao restaurado volta a ser aceito.
        drv.invoke(b"c2\n").unwrap();
        drv.on_checkpoint(2).unwrap();
        assert_eq!(drv.on_checkpoint_complete(2).unwrap(), 1);
        assert_eq!(read(drv.sink().output_path()), "c1\nc2\n");
    }

    #[test]
    fn interrupted_commit_is_redone_without_duplicates() {
        let d = tempfile::tempdir().unwrap();
        let mut drv = driver(d.path());
        drv.invoke(b"a\n").unwrap();
        drv.on_checkpoint(1).unwrap();
        drv.on_checkpoint_complete(1).unwrap();
        drv.invoke(b"b\n").unwrap();
        drv.on_checkpoint(2).unwrap();
        let s = drv.sink();
        let txn_id = s.next_txn - 1;
        let pending = s.pending_path(txn_id, 2);
        let marker = s.commit_marker_path(txn_id, 2);
        let out = s.output_path().to_path_buf();
        // Crash após decidir o commit (marcador base=2) e após o rename da
        // saída, mas antes de remover o pending.
        fs::write(&marker, b"2").unwrap();
        fs::write(&out, b"a\nb\n").unwrap();
        assert!(pending.exists());
        let mut drv = driver(d.path());
        assert_eq!(drv.recover(Some(1)).unwrap(), (1, 0));
        assert_eq!(read(&out), "a\nb\n");
        assert!(!pending.exists() && !marker.exists());
    }

    struct FailingPreCommit {
        aborted: usize,
    }

    impl TwoPhaseCommitSink for FailingPreCommit {
        type Txn = TxnState;
        fn begin_transaction(&mut self) -> Result<TxnState> {
            Ok(TxnState::Open)
        }
        fn invoke(&mut self, _txn: &mut TxnState, _payload: &[u8]) -> Result<()> {
            Ok(())
        }
        fn pre_commit(&mut self, _txn: &mut TxnState, _checkpoint_id: u64) -> Result<()> {
            Err(io::Error::other("disco cheio").into())
        }
        fn commit(&mut self, txn: &mut TxnState) -> Result<()> {
            *txn = TxnState::Committed;
            Ok(())
        }
        fn abort(&mut self, txn: &mut TxnState) -> Result<()> {
            *txn = TxnState::Aborted;
            self.aborted += 1;
            Ok(())
        }
    }

    #[test]
    fn pre_commit_failure_aborts_transaction() {
        let mut drv = TwoPhaseCommitDriver::new(FailingPreCommit { aborted: 0 });
        drv.invoke(b"x").unwrap();
        assert!(drv.on_checkpoint(1).is_err());
        assert_eq!(drv.sink().aborted, 1);
        assert!(!drv.has_open_transaction());
        assert!(drv.pending_checkpoints().is_empty());
    }

    #[test]
    fn adapter_writes_through_sink_trait() {
        let d = tempfile::tempdir().unwrap();
        let mut a = TwoPhaseSinkAdapter::open(d.path()).unwrap();
        let wr = WindowResult::new(
            "k".to_string(),
            0,
            10,
            1i64,
            crate::types::Offset::new(0, 0),
        );
        a.invoke(&wr).unwrap();
        Sink::<String, i64>::flush(&mut a).unwrap();
        assert!(a.driver().has_open_transaction());
        a.on_checkpoint(0).unwrap();
        assert_eq!(a.on_checkpoint_complete(0).unwrap(), 1);
        assert_eq!(read(a.output_path()).lines().count(), 1);
    }
}
