//! Disco simulado com semântica de durabilidade realista.
//!
//! Escritas vão primeiro para um cache volátil (visível a leituras do próprio
//! processo) e só se tornam duráveis após `sync`. Num crash, cada operação
//! pendente pode sobreviver inteira, ser rasgada (apenas um prefixo é
//! gravado) ou ser perdida. Opcionalmente o `sync` "mente" (fsync perdido).

use std::collections::BTreeMap;

use super::rng::SimRng;
use super::{Result, SimError};

/// Parâmetros do disco simulado.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskConfig {
    /// Probabilidade (ppm) de uma operação pendente sobreviver inteira a um crash.
    pub crash_keep_ppm: u32,
    /// Probabilidade (ppm) de uma escrita pendente ser rasgada (prefixo) no crash.
    pub crash_torn_ppm: u32,
    /// Probabilidade (ppm) de um `sync` retornar sucesso sem persistir nada.
    pub fsync_lie_ppm: u32,
    /// Tamanho máximo de cada arquivo.
    pub max_file_size: usize,
    /// Número máximo de arquivos.
    pub max_files: usize,
    /// Máximo de operações pendentes (não sincronizadas) por arquivo.
    pub max_pending_ops: usize,
}

impl Default for DiskConfig {
    fn default() -> Self {
        Self {
            crash_keep_ppm: 300_000,
            crash_torn_ppm: 300_000,
            fsync_lie_ppm: 0,
            max_file_size: 1 << 20,
            max_files: 64,
            max_pending_ops: 4096,
        }
    }
}

impl DiskConfig {
    /// Verifica a coerência da configuração.
    pub fn validate(&self) -> Result<()> {
        if self.crash_keep_ppm > 1_000_000
            || self.crash_torn_ppm > 1_000_000
            || self.fsync_lie_ppm > 1_000_000
            || self.crash_keep_ppm.saturating_add(self.crash_torn_ppm) > 1_000_000
        {
            return Err(SimError::InvalidConfig(
                "probabilidades de disco fora de [0, 1_000_000]".into(),
            ));
        }
        Ok(())
    }
}

/// Resumo do que aconteceu com as operações pendentes num crash.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CrashReport {
    /// Operações que sobreviveram inteiras.
    pub kept: u32,
    /// Escritas rasgadas (apenas um prefixo gravado).
    pub torn: u32,
    /// Operações perdidas.
    pub dropped: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Op {
    Write { off: usize, data: Vec<u8> },
    Truncate(usize),
}

fn apply(buf: &mut Vec<u8>, op: &Op) {
    match op {
        Op::Write { off, data } => {
            let Some(end) = off.checked_add(data.len()) else {
                return;
            };
            if buf.len() < end {
                buf.resize(end, 0);
            }
            buf[*off..end].copy_from_slice(data);
        }
        Op::Truncate(n) => buf.resize(*n, 0),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct FileState {
    durable: Vec<u8>,
    cache: Vec<u8>,
    pending: Vec<Op>,
}

/// Disco de um nó: conjunto de arquivos nomeados.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SimDisk {
    cfg: DiskConfig,
    files: BTreeMap<String, FileState>,
    lost_syncs: u64,
}

impl SimDisk {
    /// Cria um disco vazio validando a configuração.
    pub fn new(cfg: DiskConfig) -> Result<Self> {
        cfg.validate()?;
        Ok(Self {
            cfg,
            files: BTreeMap::new(),
            lost_syncs: 0,
        })
    }

    fn file_mut(&mut self, name: &str) -> Result<&mut FileState> {
        if !self.files.contains_key(name) {
            if self.files.len() >= self.cfg.max_files {
                return Err(SimError::LimitExceeded("arquivos no disco"));
            }
            self.files.insert(name.to_string(), FileState::default());
        }
        self.files
            .get_mut(name)
            .ok_or(SimError::LimitExceeded("arquivos no disco"))
    }

    fn push_op(&mut self, name: &str, op: Op) -> Result<()> {
        let max_pending = self.cfg.max_pending_ops;
        let f = self.file_mut(name)?;
        if f.pending.len() >= max_pending {
            return Err(SimError::LimitExceeded("operações pendentes no disco"));
        }
        apply(&mut f.cache, &op);
        f.pending.push(op);
        Ok(())
    }

    /// Escreve `data` em `offset` (preenche com zeros se além do fim).
    pub fn write(&mut self, name: &str, offset: usize, data: &[u8]) -> Result<()> {
        let end = offset
            .checked_add(data.len())
            .ok_or(SimError::FileTooLarge(usize::MAX))?;
        if end > self.cfg.max_file_size {
            return Err(SimError::FileTooLarge(end));
        }
        self.push_op(
            name,
            Op::Write {
                off: offset,
                data: data.to_vec(),
            },
        )
    }

    /// Acrescenta `data` ao fim visível do arquivo; devolve o offset usado.
    pub fn append(&mut self, name: &str, data: &[u8]) -> Result<usize> {
        let off = self.len(name);
        self.write(name, off, data)?;
        Ok(off)
    }

    /// Redimensiona o arquivo para `len` bytes.
    pub fn truncate(&mut self, name: &str, len: usize) -> Result<()> {
        if len > self.cfg.max_file_size {
            return Err(SimError::FileTooLarge(len));
        }
        self.push_op(name, Op::Truncate(len))
    }

    /// Conteúdo visível (cache) do arquivo; vazio se não existir.
    pub fn read(&self, name: &str) -> Vec<u8> {
        self.files
            .get(name)
            .map(|f| f.cache.clone())
            .unwrap_or_default()
    }

    /// Conteúdo garantidamente durável do arquivo.
    pub fn read_durable(&self, name: &str) -> Vec<u8> {
        self.files
            .get(name)
            .map(|f| f.durable.clone())
            .unwrap_or_default()
    }

    /// Tamanho visível do arquivo.
    pub fn len(&self, name: &str) -> usize {
        self.files.get(name).map_or(0, |f| f.cache.len())
    }

    /// Verdadeiro se o disco não tem nenhum arquivo.
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// Número de operações ainda não sincronizadas no arquivo.
    pub fn pending_ops(&self, name: &str) -> usize {
        self.files.get(name).map_or(0, |f| f.pending.len())
    }

    /// Quantos `sync` retornaram sucesso sem persistir (fsync perdido).
    pub fn lost_syncs(&self) -> u64 {
        self.lost_syncs
    }

    /// Torna duráveis as operações pendentes (a menos que o fsync "minta").
    pub fn sync(&mut self, name: &str, rng: &mut SimRng) {
        let lie = rng.chance_ppm(self.cfg.fsync_lie_ppm);
        if let Some(f) = self.files.get_mut(name) {
            if f.pending.is_empty() {
                return;
            }
            if lie {
                self.lost_syncs = self.lost_syncs.saturating_add(1);
                return;
            }
            f.durable = f.cache.clone();
            f.pending.clear();
        }
    }

    /// Simula um crash: operações pendentes sobrevivem, são rasgadas ou perdidas.
    /// Após o crash, leituras enxergam apenas o estado durável resultante.
    pub fn crash(&mut self, rng: &mut SimRng) -> CrashReport {
        let mut rep = CrashReport::default();
        let keep = u64::from(self.cfg.crash_keep_ppm);
        let torn = keep + u64::from(self.cfg.crash_torn_ppm);
        for f in self.files.values_mut() {
            let ops = std::mem::take(&mut f.pending);
            for op in ops {
                let r = rng.below(1_000_000);
                if r < keep {
                    apply(&mut f.durable, &op);
                    rep.kept += 1;
                } else if r < torn {
                    match &op {
                        Op::Write { off, data } if data.len() > 1 => {
                            let k = rng.range(1, data.len() as u64) as usize;
                            let part = Op::Write {
                                off: *off,
                                data: data[..k].to_vec(),
                            };
                            apply(&mut f.durable, &part);
                            rep.torn += 1;
                        }
                        _ => rep.dropped += 1,
                    }
                } else {
                    rep.dropped += 1;
                }
            }
            f.cache = f.durable.clone();
        }
        rep
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disco(keep: u32, torn: u32, lie: u32) -> SimDisk {
        SimDisk::new(DiskConfig {
            crash_keep_ppm: keep,
            crash_torn_ppm: torn,
            fsync_lie_ppm: lie,
            ..DiskConfig::default()
        })
        .unwrap()
    }

    #[test]
    fn leitura_ve_cache_antes_do_sync() {
        let mut d = disco(0, 0, 0);
        d.write("a", 0, b"hello").unwrap();
        assert_eq!(d.read("a"), b"hello");
        assert!(d.read_durable("a").is_empty());
        assert_eq!(d.pending_ops("a"), 1);
        assert_eq!(d.len("a"), 5);
        assert_eq!(d.read("nada"), Vec::<u8>::new());
    }

    #[test]
    fn dados_sincronizados_sobrevivem_ao_crash() {
        let mut d = disco(0, 0, 0);
        let mut rng = SimRng::new(1);
        d.append("a", b"abc").unwrap();
        d.sync("a", &mut rng);
        d.append("a", b"def").unwrap();
        let rep = d.crash(&mut rng);
        assert_eq!(rep.dropped, 1);
        assert_eq!(d.read("a"), b"abc");
        assert_eq!(d.pending_ops("a"), 0);
    }

    #[test]
    fn crash_pode_manter_tudo() {
        let mut d = disco(1_000_000, 0, 0);
        let mut rng = SimRng::new(1);
        d.append("a", b"abc").unwrap();
        d.truncate("a", 2).unwrap();
        let rep = d.crash(&mut rng);
        assert_eq!(rep.kept, 2);
        assert_eq!(d.read("a"), b"ab");
    }

    #[test]
    fn escrita_rasgada_grava_prefixo_proprio() {
        let mut d = disco(0, 1_000_000, 0);
        let mut rng = SimRng::new(9);
        d.append("a", b"0123456789").unwrap();
        let rep = d.crash(&mut rng);
        assert_eq!(rep.torn, 1);
        let got = d.read("a");
        assert!(!got.is_empty() && got.len() < 10);
        assert_eq!(&got[..], &b"0123456789"[..got.len()]);
    }

    #[test]
    fn fsync_perdido_nao_persiste() {
        let mut d = disco(0, 0, 1_000_000);
        let mut rng = SimRng::new(1);
        d.append("a", b"xyz").unwrap();
        d.sync("a", &mut rng);
        assert_eq!(d.lost_syncs(), 1);
        assert_eq!(d.pending_ops("a"), 1);
        d.crash(&mut rng);
        assert!(d.read("a").is_empty());
    }

    #[test]
    fn escrita_alem_do_fim_preenche_com_zeros() {
        let mut d = disco(0, 0, 0);
        d.write("a", 3, b"x").unwrap();
        assert_eq!(d.read("a"), vec![0, 0, 0, b'x']);
        d.truncate("a", 6).unwrap();
        assert_eq!(d.len("a"), 6);
        let off = d.append("a", b"y").unwrap();
        assert_eq!(off, 6);
    }

    #[test]
    fn limites_sao_aplicados() {
        let mut d = SimDisk::new(DiskConfig {
            max_file_size: 8,
            max_files: 1,
            max_pending_ops: 2,
            ..DiskConfig::default()
        })
        .unwrap();
        assert!(matches!(
            d.write("a", 0, &[0; 9]),
            Err(SimError::FileTooLarge(9))
        ));
        assert!(matches!(
            d.write("a", usize::MAX, &[0; 2]),
            Err(SimError::FileTooLarge(_))
        ));
        assert!(matches!(d.truncate("a", 9), Err(SimError::FileTooLarge(9))));
        d.write("a", 0, b"1").unwrap();
        d.write("a", 1, b"2").unwrap();
        assert!(matches!(
            d.write("a", 2, b"3"),
            Err(SimError::LimitExceeded(_))
        ));
        assert!(matches!(
            d.write("b", 0, b"1"),
            Err(SimError::LimitExceeded(_))
        ));
        assert!(!d.is_empty());
    }

    #[test]
    fn valida_configuracao() {
        let ruim = DiskConfig {
            crash_keep_ppm: 700_000,
            crash_torn_ppm: 700_000,
            ..DiskConfig::default()
        };
        assert!(SimDisk::new(ruim).is_err());
        assert!(DiskConfig::default().validate().is_ok());
    }

    #[test]
    fn crash_e_deterministico_por_semente() {
        let run = |seed| {
            let mut d = disco(300_000, 300_000, 0);
            let mut rng = SimRng::new(seed);
            for i in 0..20u8 {
                d.append("a", &[i; 7]).unwrap();
            }
            d.crash(&mut rng);
            d.read("a")
        };
        assert_eq!(run(4), run(4));
        assert_ne!(run(4), run(5));
    }
}
