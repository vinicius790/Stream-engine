//! Agregação em duas fases: combinação parcial local e mescla global.
//!
//! Cada partição combina seus registros localmente ([`LocalCombiner`], memória limitada por
//! `max_keys`, com descarga parcial quando enche) e os parciais são mesclados globalmente
//! ([`GlobalMerger`]). Como [`PartialAgg::merge`] é associativa e comutativa, o resultado é
//! idêntico à agregação direta ([`direct_aggregate`]) para qualquer particionamento, limite
//! de memória ou uso de salgamento de chaves quentes ([`HotKeySplitter`]).
//!
//! ```text
//! let direto = direct_aggregate(&registros)?;
//! let duas_fases = two_phase_aggregate(&particoes, 128, Some(&splitter))?;
//! assert_eq!(direto, duas_fases);
//! ```

use std::collections::BTreeMap;

use super::error::{AdaptiveError, Result};
use super::splitter::HotKeySplitter;

/// Agregado parcial de valores `i64`: contagem, soma, mínimo e máximo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartialAgg {
    /// Quantidade de valores.
    pub count: u64,
    /// Soma dos valores.
    pub sum: i128,
    /// Menor valor (`i64::MAX` se vazio).
    pub min: i64,
    /// Maior valor (`i64::MIN` se vazio).
    pub max: i64,
}

impl Default for PartialAgg {
    /// Elemento neutro da mescla (agregado vazio).
    fn default() -> Self {
        Self {
            count: 0,
            sum: 0,
            min: i64::MAX,
            max: i64::MIN,
        }
    }
}

impl PartialAgg {
    /// Agregado de um único valor.
    pub fn from_value(v: i64) -> Self {
        Self {
            count: 1,
            sum: i128::from(v),
            min: v,
            max: v,
        }
    }

    /// Mescla outro parcial neste. Em estouro devolve erro e não altera `self`.
    pub fn merge(&mut self, other: &PartialAgg) -> Result<()> {
        let count = self
            .count
            .checked_add(other.count)
            .ok_or(AdaptiveError::Overflow("contagem do agregado"))?;
        let sum = self
            .sum
            .checked_add(other.sum)
            .ok_or(AdaptiveError::Overflow("soma do agregado"))?;
        self.count = count;
        self.sum = sum;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        Ok(())
    }

    /// Média, ou `0.0` se vazio.
    pub fn mean(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum as f64 / self.count as f64
        }
    }
}

/// Agregação direta (referência): um único passe sem fases.
pub fn direct_aggregate(records: &[(String, i64)]) -> Result<BTreeMap<String, PartialAgg>> {
    let mut out: BTreeMap<String, PartialAgg> = BTreeMap::new();
    for (k, v) in records {
        out.entry(k.clone())
            .or_default()
            .merge(&PartialAgg::from_value(*v))?;
    }
    Ok(out)
}

/// Fase 1: combinador local de memória limitada.
///
/// Mantém até `max_keys` chaves (já salgadas, se houver splitter). Quando uma chave nova não
/// cabe, os parciais acumulados são devolvidos por [`LocalCombiner::add`] e devem ser
/// encaminhados à fase global.
#[derive(Debug, Clone)]
pub struct LocalCombiner {
    max_keys: usize,
    splitter: Option<HotKeySplitter>,
    map: BTreeMap<String, PartialAgg>,
    seq: u64,
}

impl LocalCombiner {
    /// Cria o combinador (`max_keys >= 1`), opcionalmente salgando chaves quentes.
    pub fn new(max_keys: usize, splitter: Option<HotKeySplitter>) -> Result<Self> {
        if max_keys == 0 {
            return Err(AdaptiveError::InvalidConfig(
                "max_keys deve ser >= 1".into(),
            ));
        }
        Ok(Self {
            max_keys,
            splitter,
            map: BTreeMap::new(),
            seq: 0,
        })
    }

    /// Quantidade de chaves em memória.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// `true` se não há parciais acumulados.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Acrescenta um registro. Devolve `Some(parciais)` quando foi preciso descarregar.
    pub fn add(&mut self, key: &str, value: i64) -> Result<Option<Vec<(String, PartialAgg)>>> {
        let routed = match &self.splitter {
            Some(s) => s.route(key, self.seq),
            None => key.to_string(),
        };
        let mut flushed = None;
        if !self.map.contains_key(&routed) && self.map.len() >= self.max_keys {
            flushed = Some(std::mem::take(&mut self.map).into_iter().collect());
        }
        self.map
            .entry(routed)
            .or_default()
            .merge(&PartialAgg::from_value(value))?;
        self.seq = self.seq.wrapping_add(1);
        Ok(flushed)
    }

    /// Esvazia o combinador devolvendo os parciais em ordem de chave.
    pub fn drain(&mut self) -> Vec<(String, PartialAgg)> {
        std::mem::take(&mut self.map).into_iter().collect()
    }
}

/// Fase 2: mesclador global; desfaz o salgamento e soma os parciais por chave original.
#[derive(Debug, Clone)]
pub struct GlobalMerger {
    splitter: Option<HotKeySplitter>,
    max_groups: usize,
    groups: BTreeMap<String, PartialAgg>,
}

impl GlobalMerger {
    /// Cria o mesclador. O `splitter` deve ter a mesma configuração usada na fase local.
    /// `max_groups` limita as chaves distintas do resultado (`>= 1`).
    pub fn new(splitter: Option<HotKeySplitter>, max_groups: usize) -> Result<Self> {
        if max_groups == 0 {
            return Err(AdaptiveError::InvalidConfig(
                "max_groups deve ser >= 1".into(),
            ));
        }
        Ok(Self {
            splitter,
            max_groups,
            groups: BTreeMap::new(),
        })
    }

    /// Incorpora um parcial vindo da fase local.
    pub fn merge_partial(&mut self, routed_key: &str, agg: &PartialAgg) -> Result<()> {
        let base = match &self.splitter {
            Some(s) => s.base_key(routed_key),
            None => routed_key,
        };
        if !self.groups.contains_key(base) && self.groups.len() >= self.max_groups {
            return Err(AdaptiveError::CapacityExceeded(format!(
                "mais de {} grupos distintos",
                self.max_groups
            )));
        }
        self.groups.entry(base.to_string()).or_default().merge(agg)
    }

    /// Resultado acumulado até agora.
    pub fn result(&self) -> &BTreeMap<String, PartialAgg> {
        &self.groups
    }

    /// Consome o mesclador devolvendo o resultado.
    pub fn into_result(self) -> BTreeMap<String, PartialAgg> {
        self.groups
    }
}

/// Executa as duas fases sobre `partitions` (um combinador local por partição) e devolve o
/// resultado, que é igual ao de [`direct_aggregate`] sobre a concatenação das partições.
pub fn two_phase_aggregate(
    partitions: &[Vec<(String, i64)>],
    max_keys: usize,
    splitter: Option<&HotKeySplitter>,
) -> Result<BTreeMap<String, PartialAgg>> {
    let mut global = GlobalMerger::new(splitter.cloned(), usize::MAX)?;
    for part in partitions {
        let mut local = LocalCombiner::new(max_keys, splitter.cloned())?;
        for (k, v) in part {
            if let Some(flushed) = local.add(k, *v)? {
                for (rk, agg) in &flushed {
                    global.merge_partial(rk, agg)?;
                }
            }
        }
        for (rk, agg) in &local.drain() {
            global.merge_partial(rk, agg)?;
        }
    }
    Ok(global.into_result())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lcg(s: &mut u64) -> u64 {
        *s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *s >> 33
    }

    fn gerar(seed: u64, n: usize) -> Vec<(String, i64)> {
        let mut s = seed;
        (0..n)
            .map(|_| {
                let r = lcg(&mut s);
                let k = if r & 1 == 0 {
                    "quente".to_string()
                } else {
                    format!("k{}", r % 23)
                };
                (k, (lcg(&mut s) % 2001) as i64 - 1000)
            })
            .collect()
    }

    fn particionar(rs: &[(String, i64)], p: usize) -> Vec<Vec<(String, i64)>> {
        let mut out = vec![Vec::new(); p];
        for (i, r) in rs.iter().enumerate() {
            out[(i * 7 + i / 3) % p].push(r.clone());
        }
        out
    }

    #[test]
    fn partial_basico() {
        let mut a = PartialAgg::from_value(5);
        a.merge(&PartialAgg::from_value(-3)).unwrap();
        assert_eq!((a.count, a.sum, a.min, a.max), (2, 2, -3, 5));
        assert!((a.mean() - 1.0).abs() < 1e-12);
        assert_eq!(PartialAgg::default().mean(), 0.0);
    }

    #[test]
    fn neutro_e_comutatividade() {
        let x = PartialAgg::from_value(9);
        let mut a = PartialAgg::default();
        a.merge(&x).unwrap();
        assert_eq!(a, x);
        let y = PartialAgg::from_value(-4);
        let mut xy = x;
        xy.merge(&y).unwrap();
        let mut yx = y;
        yx.merge(&x).unwrap();
        assert_eq!(xy, yx);
    }

    #[test]
    fn overflow_nao_altera() {
        let mut a = PartialAgg {
            count: u64::MAX,
            ..PartialAgg::from_value(1)
        };
        let antes = a;
        assert_eq!(
            a.merge(&PartialAgg::from_value(1)),
            Err(AdaptiveError::Overflow("contagem do agregado"))
        );
        assert_eq!(a, antes);
        let mut b = PartialAgg {
            sum: i128::MAX,
            ..PartialAgg::from_value(1)
        };
        assert!(b.merge(&PartialAgg::from_value(1)).is_err());
        assert_eq!(b.sum, i128::MAX);
    }

    #[test]
    fn config_invalida() {
        assert!(LocalCombiner::new(0, None).is_err());
        assert!(GlobalMerger::new(None, 0).is_err());
    }

    #[test]
    fn combinador_descarrega_ao_encher() {
        let mut c = LocalCombiner::new(2, None).unwrap();
        assert!(c.is_empty());
        assert!(c.add("a", 1).unwrap().is_none());
        assert!(c.add("b", 2).unwrap().is_none());
        assert!(c.add("a", 3).unwrap().is_none());
        assert_eq!(c.len(), 2);
        let f = c.add("c", 4).unwrap().unwrap();
        assert_eq!(f.len(), 2);
        assert_eq!(f[0].0, "a");
        assert_eq!(f[0].1.sum, 4);
        assert_eq!(c.len(), 1);
        let resto = c.drain();
        assert_eq!(resto[0].0, "c");
        assert!(c.is_empty());
    }

    #[test]
    fn duas_fases_igual_a_direta_em_varios_cenarios() {
        let mut splitter = HotKeySplitter::new(4, 4).unwrap();
        splitter.mark_hot("quente").unwrap();
        for seed in 1..=5u64 {
            let rs = gerar(seed, 600);
            let direto = direct_aggregate(&rs).unwrap();
            for p in [1usize, 2, 3, 7] {
                let partes = particionar(&rs, p);
                for max_keys in [1usize, 3, 10, 1000] {
                    let a = two_phase_aggregate(&partes, max_keys, None).unwrap();
                    assert_eq!(a, direto, "sem sal seed={seed} p={p} mk={max_keys}");
                    let b = two_phase_aggregate(&partes, max_keys, Some(&splitter)).unwrap();
                    assert_eq!(b, direto, "com sal seed={seed} p={p} mk={max_keys}");
                }
            }
        }
    }

    #[test]
    fn salgamento_realmente_gera_subchaves() {
        let mut splitter = HotKeySplitter::new(4, 1).unwrap();
        splitter.mark_hot("quente").unwrap();
        let mut c = LocalCombiner::new(100, Some(splitter)).unwrap();
        for _ in 0..200 {
            c.add("quente", 1).unwrap();
        }
        let parciais = c.drain();
        assert!(parciais.len() > 1 && parciais.len() <= 4);
        assert!(parciais.iter().all(|(k, _)| k.starts_with("quente#~")));
        let total: u64 = parciais.iter().map(|(_, a)| a.count).sum();
        assert_eq!(total, 200);
    }

    #[test]
    fn entrada_vazia() {
        assert!(direct_aggregate(&[]).unwrap().is_empty());
        assert!(two_phase_aggregate(&[], 4, None).unwrap().is_empty());
        assert!(two_phase_aggregate(&[Vec::new()], 4, None)
            .unwrap()
            .is_empty());
        assert!(two_phase_aggregate(&[], 0, None).is_ok());
        assert!(two_phase_aggregate(&[Vec::new()], 0, None).is_err());
    }

    #[test]
    fn mesclador_respeita_limite_de_grupos() {
        let mut g = GlobalMerger::new(None, 2).unwrap();
        let a = PartialAgg::from_value(1);
        g.merge_partial("x", &a).unwrap();
        g.merge_partial("y", &a).unwrap();
        g.merge_partial("x", &a).unwrap();
        assert!(matches!(
            g.merge_partial("z", &a),
            Err(AdaptiveError::CapacityExceeded(_))
        ));
        assert_eq!(g.result().len(), 2);
        assert_eq!(g.result()["x"].count, 2);
    }

    #[test]
    fn extremos_i64_somam_sem_estouro() {
        let rs = vec![
            ("a".to_string(), i64::MAX),
            ("a".to_string(), i64::MAX),
            ("a".to_string(), i64::MIN),
        ];
        let d = direct_aggregate(&rs).unwrap();
        assert_eq!(d["a"].sum, i128::from(i64::MAX) * 2 + i128::from(i64::MIN));
        let t = two_phase_aggregate(std::slice::from_ref(&rs), 1, None).unwrap();
        assert_eq!(d, t);
        assert_eq!((t["a"].min, t["a"].max), (i64::MIN, i64::MAX));
    }
}
