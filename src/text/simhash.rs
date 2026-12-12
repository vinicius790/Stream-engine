//! SimHash de 64 bits, distância de Hamming e índice de busca por blocos.
//!
//! # Fingerprint
//!
//! Cada característica recebe um hash de 64 bits com semente. Para cada
//! posição de bit, soma-se `+peso` se o bit do hash é 1 e `-peso` se é 0; o bit
//! do fingerprint é 1 quando a soma é positiva (empate vale 0). Textos
//! parecidos compartilham a maioria das características e, portanto, a maioria
//! dos sinais: a distância de Hamming entre eles é pequena (em média, ~32 bits
//! para textos sem relação).
//!
//! # Índice
//!
//! [`SimHashIndex`] divide os 64 bits em `d + 1` blocos disjuntos. Dois
//! fingerprints a distância `<= d` diferem em no máximo `d` bits e, pelo
//! princípio da casa dos pombos, coincidem exatamente em ao menos um bloco: a
//! busca por igualdade de bloco seguida da verificação da distância real é
//! **exata** (sem falsos negativos) para `d <= max_distance`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::error::{Result, TextError};
use super::hash::hash_str;
use super::tokenizer::Tokenizer;

/// Maior `max_distance` aceito pelo [`SimHashIndex`] (blocos de >= 4 bits).
const MAX_INDEX_DISTANCE: u32 = 15;

/// Distância de Hamming entre dois valores de 64 bits.
pub fn hamming_distance(a: u64, b: u64) -> u32 {
    (a ^ b).count_ones()
}

/// Fingerprint SimHash de 64 bits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct SimHash(u64);

impl SimHash {
    /// Constrói a partir dos 64 bits brutos.
    pub fn from_bits(bits: u64) -> Self {
        Self(bits)
    }

    /// Os 64 bits do fingerprint.
    pub fn bits(self) -> u64 {
        self.0
    }

    /// Distância de Hamming para `other`.
    pub fn hamming(self, other: SimHash) -> u32 {
        hamming_distance(self.0, other.0)
    }

    /// Similaridade `1 - hamming / 64`, em `[0, 1]`.
    pub fn similarity(self, other: SimHash) -> f64 {
        1.0 - f64::from(self.hamming(other)) / 64.0
    }

    /// `true` se a distância de Hamming para `other` é `<= max_distance`.
    pub fn is_near(self, other: SimHash, max_distance: u32) -> bool {
        self.hamming(other) <= max_distance
    }
}

/// Gerador de fingerprints SimHash com semente.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SimHasher {
    seed: u64,
}

impl SimHasher {
    /// Cria o gerador com a semente do hash de características.
    pub fn new(seed: u64) -> Self {
        Self { seed }
    }

    /// Semente em uso.
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Fingerprint de um multiconjunto de características (cada ocorrência
    /// tem peso 1). Sem características, devolve `SimHash(0)`.
    pub fn fingerprint<I, S>(&self, features: I) -> SimHash
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.fingerprint_weighted(features.into_iter().map(|f| (f, 1u32)))
    }

    /// Fingerprint de características com peso. As somas por bit usam
    /// aritmética saturada.
    pub fn fingerprint_weighted<I, S>(&self, features: I) -> SimHash
    where
        I: IntoIterator<Item = (S, u32)>,
        S: AsRef<str>,
    {
        let mut acc = [0i64; 64];
        for (f, w) in features {
            let h = hash_str(f.as_ref(), self.seed);
            let w = i64::from(w);
            for (i, a) in acc.iter_mut().enumerate() {
                if (h >> i) & 1 == 1 {
                    *a = a.saturating_add(w);
                } else {
                    *a = a.saturating_sub(w);
                }
            }
        }
        let mut bits = 0u64;
        for (i, a) in acc.iter().enumerate() {
            if *a > 0 {
                bits |= 1u64 << i;
            }
        }
        SimHash(bits)
    }

    /// Fingerprint de um texto: tokens do `tokenizer` ponderados pela
    /// frequência no texto.
    pub fn fingerprint_text(&self, tokenizer: &Tokenizer, text: &str) -> SimHash {
        let counts = tokenizer.term_counts(text);
        self.fingerprint_weighted(
            counts
                .into_iter()
                .map(|(t, c)| (t, u32::try_from(c).unwrap_or(u32::MAX))),
        )
    }
}

/// Resultado de uma consulta ao [`SimHashIndex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimHashMatch {
    /// Id do item.
    pub id: u64,
    /// Distância de Hamming até a consulta.
    pub distance: u32,
}

/// Índice exato de fingerprints dentro de uma distância de Hamming máxima.
#[derive(Debug, Clone)]
pub struct SimHashIndex {
    max_distance: u32,
    max_items: usize,
    /// `(deslocamento, largura)` de cada bloco.
    blocks: Vec<(u32, u32)>,
    tables: Vec<HashMap<u64, Vec<u64>>>,
    items: BTreeMap<u64, SimHash>,
}

fn block_key(bits: u64, shift: u32, width: u32) -> u64 {
    let mask = 1u64.checked_shl(width).map_or(u64::MAX, |v| v - 1);
    (bits >> shift) & mask
}

impl SimHashIndex {
    /// Cria o índice para consultas até `max_distance` bits de diferença.
    ///
    /// # Erros
    ///
    /// `InvalidConfig` se `max_distance > 15` ou `max_items == 0`.
    pub fn new(max_distance: u32, max_items: usize) -> Result<Self> {
        if max_distance > MAX_INDEX_DISTANCE {
            return Err(TextError::InvalidConfig(format!(
                "max_distance deve ser <= {MAX_INDEX_DISTANCE}"
            )));
        }
        if max_items == 0 {
            return Err(TextError::InvalidConfig("max_items deve ser >= 1".into()));
        }
        let n = max_distance + 1;
        let blocks: Vec<(u32, u32)> = (0..n)
            .map(|j| {
                let lo = j * 64 / n;
                let hi = (j + 1) * 64 / n;
                (lo, hi - lo)
            })
            .collect();
        let tables = blocks.iter().map(|_| HashMap::new()).collect();
        Ok(Self {
            max_distance,
            max_items,
            blocks,
            tables,
            items: BTreeMap::new(),
        })
    }

    /// Distância máxima suportada nas consultas.
    pub fn max_distance(&self) -> u32 {
        self.max_distance
    }

    /// Nº de itens indexados.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// `true` se não há itens.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// `true` se `id` está indexado.
    pub fn contains(&self, id: u64) -> bool {
        self.items.contains_key(&id)
    }

    /// Indexa o fingerprint `fp` sob `id`.
    ///
    /// # Erros
    ///
    /// `DuplicateId` se `id` já existe; `CapacityExceeded` se o índice está cheio.
    pub fn insert(&mut self, id: u64, fp: SimHash) -> Result<()> {
        if self.items.contains_key(&id) {
            return Err(TextError::DuplicateId(id));
        }
        if self.items.len() >= self.max_items {
            return Err(TextError::CapacityExceeded(self.max_items));
        }
        for (&(shift, width), table) in self.blocks.iter().zip(self.tables.iter_mut()) {
            table
                .entry(block_key(fp.0, shift, width))
                .or_default()
                .push(id);
        }
        self.items.insert(id, fp);
        Ok(())
    }

    /// Remove `id`. Devolve `true` se existia.
    pub fn remove(&mut self, id: u64) -> bool {
        let Some(fp) = self.items.remove(&id) else {
            return false;
        };
        for (&(shift, width), table) in self.blocks.iter().zip(self.tables.iter_mut()) {
            let key = block_key(fp.0, shift, width);
            let empty = match table.get_mut(&key) {
                Some(bucket) => {
                    bucket.retain(|x| *x != id);
                    bucket.is_empty()
                }
                None => false,
            };
            if empty {
                table.remove(&key);
            }
        }
        true
    }

    /// Todos os itens a distância de Hamming `<= max_distance` de `fp`, em
    /// ordem crescente de distância (empate: menor id).
    ///
    /// # Erros
    ///
    /// `InvalidArgument` se `max_distance` exceder o do índice (a garantia de
    /// busca exata só vale até esse limite).
    pub fn query(&self, fp: SimHash, max_distance: u32) -> Result<Vec<SimHashMatch>> {
        if max_distance > self.max_distance {
            return Err(TextError::InvalidArgument(format!(
                "max_distance {max_distance} excede o do índice ({})",
                self.max_distance
            )));
        }
        let mut cands = BTreeSet::new();
        for (&(shift, width), table) in self.blocks.iter().zip(&self.tables) {
            if let Some(ids) = table.get(&block_key(fp.0, shift, width)) {
                cands.extend(ids.iter().copied());
            }
        }
        let mut out: Vec<SimHashMatch> = cands
            .into_iter()
            .filter_map(|id| {
                let distance = self.items.get(&id)?.hamming(fp);
                (distance <= max_distance).then_some(SimHashMatch { id, distance })
            })
            .collect();
        out.sort_by_key(|m| (m.distance, m.id));
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::text::hash::mix64;

    fn rng(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        mix64(*state)
    }

    #[test]
    fn distancia_de_hamming() {
        assert_eq!(hamming_distance(0b1010, 0b0110), 2);
        assert_eq!(hamming_distance(7, 7), 0);
        assert_eq!(hamming_distance(0, u64::MAX), 64);
        let a = SimHash::from_bits(0xF0F0);
        assert_eq!(a.bits(), 0xF0F0);
        assert_eq!(a.hamming(a), 0);
        assert_eq!(a.similarity(a), 1.0);
        assert_eq!(a.similarity(SimHash::from_bits(!0xF0F0)), 0.0);
        assert!(a.is_near(SimHash::from_bits(0xF0F3), 2));
        assert!(!a.is_near(SimHash::from_bits(0xF0F3), 1));
    }

    #[test]
    fn fingerprint_de_uma_e_duas_caracteristicas() {
        let s = SimHasher::new(11);
        let hx = hash_str("x", 11);
        let hy = hash_str("y", 11);
        assert_eq!(s.fingerprint(["x"]).bits(), hx);
        // Bits iguais ficam; bits diferentes empatam em zero.
        assert_eq!(s.fingerprint(["x", "y"]).bits(), hx & hy);
        assert_eq!(s.fingerprint(Vec::<String>::new()), SimHash::default());
        assert_eq!(s.seed(), 11);
    }

    #[test]
    fn peso_dominante_define_o_fingerprint() {
        let s = SimHasher::new(3);
        let f = s.fingerprint_weighted([("x", 1000u32), ("y", 1), ("z", 1)]);
        assert_eq!(f, s.fingerprint(["x"]));
        // Peso zero não influencia.
        let z = s.fingerprint_weighted([("x", 1u32), ("y", 0)]);
        assert_eq!(z, s.fingerprint(["x"]));
    }

    #[test]
    fn independe_da_ordem_e_depende_da_semente() {
        let a = SimHasher::new(1).fingerprint(["a", "b", "c", "a"]);
        let b = SimHasher::new(1).fingerprint(["c", "a", "a", "b"]);
        assert_eq!(a, b);
        assert_ne!(a, SimHasher::new(2).fingerprint(["a", "b", "c", "a"]));
    }

    #[test]
    fn texto_quase_duplicado_vs_sem_relacao() {
        let s = SimHasher::new(42);
        let tok = Tokenizer::default();
        let doc = |prefixo: &str, n: usize| -> String {
            (0..n)
                .map(|i| format!("{prefixo}{i}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        let a = doc("a", 200);
        let mut tokens: Vec<String> = a.split(' ').map(String::from).collect();
        for (i, t) in tokens.iter_mut().enumerate().take(3) {
            *t = format!("trocado{i}");
        }
        let a2 = tokens.join(" ");
        let b = doc("b", 200);
        let fa = s.fingerprint_text(&tok, &a);
        let fa2 = s.fingerprint_text(&tok, &a2);
        let fb = s.fingerprint_text(&tok, &b);
        assert!(fa.hamming(fa2) <= 16, "perto: {}", fa.hamming(fa2));
        assert!(fa.hamming(fb) >= 14, "longe: {}", fa.hamming(fb));
        assert!(fa.hamming(fa2) < fa.hamming(fb));
    }

    #[test]
    fn texto_ignora_caixa_e_pontuacao() {
        let s = SimHasher::default();
        let tok = Tokenizer::default();
        assert_eq!(
            s.fingerprint_text(&tok, "Gato PRETO, gato!"),
            s.fingerprint_text(&tok, "gato preto gato")
        );
        assert_eq!(s.fingerprint_text(&tok, "..."), SimHash::default());
    }

    #[test]
    fn configuracao_do_indice() {
        assert!(matches!(
            SimHashIndex::new(16, 10),
            Err(TextError::InvalidConfig(_))
        ));
        assert!(matches!(
            SimHashIndex::new(3, 0),
            Err(TextError::InvalidConfig(_))
        ));
        let idx = SimHashIndex::new(0, 1).unwrap();
        assert_eq!(idx.max_distance(), 0);
        assert_eq!(SimHashIndex::new(15, 1).unwrap().blocks.len(), 16);
    }

    #[test]
    fn blocos_cobrem_64_bits_sem_sobreposicao() {
        for d in 0..=MAX_INDEX_DISTANCE {
            let idx = SimHashIndex::new(d, 1).unwrap();
            let mut proximo = 0;
            for &(shift, width) in &idx.blocks {
                assert_eq!(shift, proximo);
                assert!(width >= 4);
                proximo += width;
            }
            assert_eq!(proximo, 64);
        }
    }

    fn flip(base: u64, bits: &[u32]) -> SimHash {
        SimHash::from_bits(bits.iter().fold(base, |acc, b| acc ^ (1u64 << b)))
    }

    #[test]
    fn consulta_por_distancia() {
        let base = 0xDEAD_BEEF_CAFE_BABEu64;
        let mut idx = SimHashIndex::new(3, 100).unwrap();
        idx.insert(10, SimHash::from_bits(base)).unwrap();
        idx.insert(11, flip(base, &[0])).unwrap();
        idx.insert(12, flip(base, &[5, 40])).unwrap();
        idx.insert(13, flip(base, &[1, 20, 33])).unwrap();
        idx.insert(14, flip(base, &[1, 2, 3, 4])).unwrap();
        idx.insert(15, SimHash::from_bits(!base)).unwrap();
        let q = SimHash::from_bits(base);
        let r = idx.query(q, 3).unwrap();
        let obtido: Vec<(u64, u32)> = r.iter().map(|m| (m.id, m.distance)).collect();
        assert_eq!(obtido, vec![(10, 0), (11, 1), (12, 2), (13, 3)]);
        assert_eq!(idx.query(q, 1).unwrap().len(), 2);
        assert_eq!(idx.query(q, 0).unwrap().len(), 1);
        assert!(matches!(
            idx.query(q, 4),
            Err(TextError::InvalidArgument(_))
        ));
    }

    #[test]
    fn consulta_e_exata_contra_forca_bruta() {
        let mut estado = 12_345u64;
        let mut idx = SimHashIndex::new(5, 2000).unwrap();
        let mut todos: Vec<(u64, SimHash)> = Vec::new();
        for id in 0..400u64 {
            let base = rng(&mut estado);
            todos.push((id * 3, SimHash::from_bits(base)));
            // Vizinho com até 5 bits trocados em posições pseudoaleatórias.
            let n = (rng(&mut estado) % 6) as usize;
            let mut v = base;
            for _ in 0..n {
                v ^= 1u64 << (rng(&mut estado) % 64);
            }
            todos.push((id * 3 + 1, SimHash::from_bits(v)));
        }
        for &(id, fp) in &todos {
            idx.insert(id, fp).unwrap();
        }
        assert_eq!(idx.len(), todos.len());
        for d in 0..=5u32 {
            for &(_, q) in todos.iter().step_by(37) {
                let mut esperado: Vec<(u32, u64)> = todos
                    .iter()
                    .filter(|(_, fp)| fp.hamming(q) <= d)
                    .map(|&(id, fp)| (fp.hamming(q), id))
                    .collect();
                esperado.sort_unstable();
                let obtido: Vec<(u32, u64)> = idx
                    .query(q, d)
                    .unwrap()
                    .iter()
                    .map(|m| (m.distance, m.id))
                    .collect();
                assert_eq!(obtido, esperado, "distância {d}");
            }
        }
    }

    #[test]
    fn erros_e_remocao() {
        let mut idx = SimHashIndex::new(2, 2).unwrap();
        let f = SimHash::from_bits(1);
        idx.insert(1, f).unwrap();
        assert_eq!(idx.insert(1, f), Err(TextError::DuplicateId(1)));
        idx.insert(2, f).unwrap();
        assert_eq!(idx.insert(3, f), Err(TextError::CapacityExceeded(2)));
        assert!(idx.contains(2));
        assert_eq!(idx.query(f, 0).unwrap().len(), 2);
        assert!(idx.remove(1));
        assert!(!idx.remove(1));
        assert_eq!(idx.query(f, 0).unwrap().len(), 1);
        assert!(idx.remove(2));
        assert!(idx.is_empty());
        assert!(idx.tables.iter().all(|t| t.is_empty()));
        // Há espaço novamente após a remoção.
        idx.insert(3, f).unwrap();
        assert_eq!(idx.len(), 1);
    }
}
