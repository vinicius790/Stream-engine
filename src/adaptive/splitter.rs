//! Divisão ("salting") de chaves quentes em N sub-chaves.
//!
//! Chaves marcadas como quentes são roteadas para `chave<SEP>salt`, com `salt` em
//! `0..fanout` derivado deterministicamente de um discriminador (por exemplo, o índice do
//! registro). Chaves frias passam inalteradas. Depois da agregação parcial por sub-chave,
//! [`HotKeySplitter::base_key`] recupera a chave original para a fase de mescla.
//!
//! ```text
//! let mut s = HotKeySplitter::new(4, 16)?;
//! s.mark_hot("user:42")?;
//! let destino = s.route("user:42", indice_do_registro); // "user:42#~2", por exemplo
//! ```

use std::collections::BTreeSet;

use super::error::{AdaptiveError, Result};
use super::heavy::HeavyHitter;

/// Separador entre a chave original e o salt.
pub const SALT_SEPARATOR: &str = "#~";

/// Fanout máximo aceito.
pub const MAX_FANOUT: u32 = 65_536;

/// Divisor de chaves quentes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotKeySplitter {
    fanout: u32,
    max_hot: usize,
    hot: BTreeSet<String>,
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

impl HotKeySplitter {
    /// Cria o divisor com `fanout` sub-chaves por chave quente (`1..=MAX_FANOUT`) e no
    /// máximo `max_hot` chaves quentes simultâneas (`>= 1`).
    pub fn new(fanout: u32, max_hot: usize) -> Result<Self> {
        if fanout == 0 || fanout > MAX_FANOUT {
            return Err(AdaptiveError::InvalidConfig(format!(
                "fanout deve estar em 1..={MAX_FANOUT}"
            )));
        }
        if max_hot == 0 {
            return Err(AdaptiveError::InvalidConfig("max_hot deve ser >= 1".into()));
        }
        Ok(Self {
            fanout,
            max_hot,
            hot: BTreeSet::new(),
        })
    }

    /// Número de sub-chaves por chave quente.
    pub fn fanout(&self) -> u32 {
        self.fanout
    }

    /// Quantidade de chaves quentes marcadas.
    pub fn hot_count(&self) -> usize {
        self.hot.len()
    }

    /// Marca uma chave como quente. Devolve `true` se era nova; erro se o limite `max_hot`
    /// seria excedido.
    pub fn mark_hot(&mut self, key: &str) -> Result<bool> {
        if self.hot.contains(key) {
            return Ok(false);
        }
        if self.hot.len() >= self.max_hot {
            return Err(AdaptiveError::CapacityExceeded(format!(
                "máximo de {} chaves quentes",
                self.max_hot
            )));
        }
        Ok(self.hot.insert(key.to_string()))
    }

    /// Remove a marca de quente. Devolve `true` se existia.
    pub fn unmark(&mut self, key: &str) -> bool {
        self.hot.remove(key)
    }

    /// `true` se a chave está marcada como quente.
    pub fn is_hot(&self, key: &str) -> bool {
        self.hot.contains(key)
    }

    /// Substitui o conjunto de quentes pelos heavy hitters informados (apenas os
    /// `guaranteed` se `only_guaranteed`), respeitando `max_hot` (mantém os primeiros).
    pub fn refresh(&mut self, hitters: &[HeavyHitter<String>], only_guaranteed: bool) {
        self.hot = hitters
            .iter()
            .filter(|h| !only_guaranteed || h.guaranteed)
            .take(self.max_hot)
            .map(|h| h.key.clone())
            .collect();
    }

    /// Salt determinístico em `0..fanout` para um discriminador.
    pub fn salt_for(&self, discriminator: u64) -> u32 {
        (splitmix64(discriminator) % u64::from(self.fanout)) as u32
    }

    /// Roteia uma chave: quente vira `chave#~salt`; fria permanece igual.
    pub fn route(&self, key: &str, discriminator: u64) -> String {
        if self.hot.contains(key) {
            format!("{key}{SALT_SEPARATOR}{}", self.salt_for(discriminator))
        } else {
            key.to_string()
        }
    }

    /// Todas as sub-chaves possíveis de uma chave (apenas ela mesma se fria).
    pub fn sub_keys(&self, key: &str) -> Vec<String> {
        if self.hot.contains(key) {
            (0..self.fanout)
                .map(|s| format!("{key}{SALT_SEPARATOR}{s}"))
                .collect()
        } else {
            vec![key.to_string()]
        }
    }

    /// Recupera a chave original de uma chave roteada. Só remove o sufixo se o prefixo é
    /// uma chave quente e o salt é válido; caso contrário devolve a entrada intacta.
    pub fn base_key<'a>(&self, routed: &'a str) -> &'a str {
        if let Some((base, salt)) = routed.rsplit_once(SALT_SEPARATOR) {
            if let Ok(n) = salt.parse::<u32>() {
                if n < self.fanout && self.hot.contains(base) {
                    return base;
                }
            }
        }
        routed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn config_invalida() {
        assert!(HotKeySplitter::new(0, 1).is_err());
        assert!(HotKeySplitter::new(MAX_FANOUT + 1, 1).is_err());
        assert!(HotKeySplitter::new(2, 0).is_err());
        assert!(HotKeySplitter::new(MAX_FANOUT, 1).is_ok());
    }

    #[test]
    fn fria_passa_inalterada() {
        let s = HotKeySplitter::new(4, 2).unwrap();
        assert_eq!(s.route("a", 7), "a");
        assert_eq!(s.sub_keys("a"), vec!["a".to_string()]);
        assert_eq!(s.base_key("a#~1"), "a#~1");
    }

    #[test]
    fn quente_espalha_em_n_subchaves() {
        let mut s = HotKeySplitter::new(4, 2).unwrap();
        assert!(s.mark_hot("k").unwrap());
        assert!(!s.mark_hot("k").unwrap());
        let mut vistos = HashSet::new();
        for d in 0..1000u64 {
            let r = s.route("k", d);
            assert!(s.sub_keys("k").contains(&r));
            assert_eq!(s.base_key(&r), "k");
            vistos.insert(r);
        }
        assert_eq!(vistos.len(), 4);
        // Determinismo.
        assert_eq!(s.route("k", 5), s.route("k", 5));
    }

    #[test]
    fn distribuicao_razoavelmente_uniforme() {
        let mut s = HotKeySplitter::new(8, 1).unwrap();
        s.mark_hot("k").unwrap();
        let mut c = [0u32; 8];
        for d in 0..8000u64 {
            c[s.salt_for(d) as usize] += 1;
        }
        assert!(c.iter().all(|&x| (700..1300).contains(&x)), "{c:?}");
    }

    #[test]
    fn limite_de_quentes() {
        let mut s = HotKeySplitter::new(2, 1).unwrap();
        s.mark_hot("a").unwrap();
        assert!(matches!(
            s.mark_hot("b"),
            Err(AdaptiveError::CapacityExceeded(_))
        ));
        assert!(s.unmark("a"));
        assert!(!s.unmark("a"));
        assert!(s.mark_hot("b").unwrap());
        assert_eq!(s.hot_count(), 1);
        assert!(s.is_hot("b"));
    }

    #[test]
    fn base_key_rejeita_salt_invalido() {
        let mut s = HotKeySplitter::new(4, 2).unwrap();
        s.mark_hot("k").unwrap();
        assert_eq!(s.base_key("k#~3"), "k");
        assert_eq!(s.base_key("k#~4"), "k#~4");
        assert_eq!(s.base_key("k#~x"), "k#~x");
        assert_eq!(s.base_key("z#~1"), "z#~1");
    }

    #[test]
    fn fanout_um_nao_divide() {
        let mut s = HotKeySplitter::new(1, 1).unwrap();
        s.mark_hot("k").unwrap();
        assert_eq!(s.route("k", 99), "k#~0");
        assert_eq!(s.fanout(), 1);
    }

    #[test]
    fn refresh_usa_heavy_hitters() {
        let hh = |k: &str, g: bool| HeavyHitter {
            key: k.to_string(),
            count: 10,
            error: 0,
            guaranteed: g,
        };
        let lista = vec![hh("a", true), hh("b", false), hh("c", true)];
        let mut s = HotKeySplitter::new(2, 2).unwrap();
        s.refresh(&lista, false);
        assert!(s.is_hot("a") && s.is_hot("b") && !s.is_hot("c"));
        s.refresh(&lista, true);
        assert!(s.is_hot("a") && s.is_hot("c") && !s.is_hot("b"));
    }
}
