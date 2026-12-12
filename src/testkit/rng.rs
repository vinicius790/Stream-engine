//! PRNG determinístico SplitMix64.

use super::error::{Result, TestkitError};

/// Gerador pseudoaleatório SplitMix64 com semente explícita.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Rng {
    state: u64,
}

/// Mistura uma semente base com um índice, produzindo uma semente derivada.
///
/// O índice 0 devolve a própria semente, de modo que reexecutar um caso com a
/// semente do caso (e `cases = 1`) reproduz exatamente o mesmo valor.
pub fn mix_seed(seed: u64, index: u64) -> u64 {
    if index == 0 {
        return seed;
    }
    let mut r = Rng::new(seed ^ index.wrapping_mul(0xA076_1D64_78BD_642F));
    r.next_u64()
}

impl Rng {
    /// Cria um gerador a partir de uma semente.
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Próximo `u64` uniforme.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Inteiro uniforme em `[lo, hi]` (inclusivo).
    pub fn range_i64(&mut self, lo: i64, hi: i64) -> Result<i64> {
        let err = || TestkitError::InvalidRange {
            lo: i128::from(lo),
            hi: i128::from(hi),
        };
        if lo > hi {
            return Err(err());
        }
        let span = u128::try_from(i128::from(hi) - i128::from(lo) + 1).map_err(|_| err())?;
        let r = i128::try_from((u128::from(self.next_u64()) * span) >> 64).map_err(|_| err())?;
        i64::try_from(i128::from(lo) + r).map_err(|_| err())
    }

    /// Índice uniforme em `[0, n)`; devolve 0 quando `n == 0`.
    pub fn below(&mut self, n: usize) -> usize {
        let r = (u128::from(self.next_u64()) * (n as u128)) >> 64;
        usize::try_from(r).unwrap_or(0)
    }

    /// Booleano uniforme.
    pub fn next_bool(&mut self) -> bool {
        self.next_u64() & 1 == 1
    }

    /// `f64` uniforme em `[0, 1)`.
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Cria um gerador independente derivado do estado atual.
    pub fn fork(&mut self) -> Rng {
        Rng::new(self.next_u64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_sequences() {
        let mut a = Rng::new(42);
        let mut b = Rng::new(42);
        for _ in 0..50 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
        assert_ne!(Rng::new(1).next_u64(), Rng::new(2).next_u64());
    }

    #[test]
    fn range_bounds_and_errors() {
        let mut r = Rng::new(7);
        for _ in 0..500 {
            let v = r.range_i64(-3, 4).unwrap();
            assert!((-3..=4).contains(&v));
        }
        assert_eq!(r.range_i64(5, 5).unwrap(), 5);
        assert!(matches!(
            r.range_i64(2, 1),
            Err(TestkitError::InvalidRange { .. })
        ));
        // intervalo completo não pode estourar
        for _ in 0..50 {
            r.range_i64(i64::MIN, i64::MAX).unwrap();
        }
    }

    #[test]
    fn range_covers_all_values() {
        let mut r = Rng::new(99);
        let mut seen = [false; 5];
        for _ in 0..500 {
            seen[r.range_i64(0, 4).unwrap() as usize] = true;
        }
        assert!(seen.iter().all(|s| *s));
    }

    #[test]
    fn below_and_floats() {
        let mut r = Rng::new(3);
        assert_eq!(r.below(0), 0);
        assert_eq!(r.below(1), 0);
        for _ in 0..200 {
            assert!(r.below(10) < 10);
            let f = r.next_f64();
            assert!((0.0..1.0).contains(&f));
        }
        let trues = (0..400).filter(|_| r.next_bool()).count();
        assert!(trues > 100 && trues < 300);
    }

    #[test]
    fn mix_seed_properties() {
        assert_eq!(mix_seed(10, 0), 10);
        assert_ne!(mix_seed(10, 1), mix_seed(10, 2));
        assert_eq!(mix_seed(10, 5), mix_seed(10, 5));
    }

    #[test]
    fn fork_is_independent_but_deterministic() {
        let mut a = Rng::new(1);
        let mut b = Rng::new(1);
        let mut fa = a.fork();
        let mut fb = b.fork();
        assert_eq!(fa.next_u64(), fb.next_u64());
        assert_eq!(a, b);
    }
}
