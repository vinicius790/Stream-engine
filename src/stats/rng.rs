//! Gerador pseudoaleatório determinístico (SplitMix64) para amostragem reprodutível.
//!
//! Toda aleatoriedade do módulo vem de uma semente injetada pelo chamador: nada lê
//! relógio de parede nem fontes de entropia do sistema operacional.

/// Gerador SplitMix64: estado de 64 bits, rápido e totalmente determinístico.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Cria o gerador a partir de uma semente.
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Próximo inteiro uniforme de 64 bits.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Real uniforme em `[0, 1)` com 53 bits de precisão.
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / 9_007_199_254_740_992.0
    }

    /// Real uniforme em `(0, 1)` (nunca 0 nem 1), seguro para `ln`.
    pub fn next_open01(&mut self) -> f64 {
        ((self.next_u64() >> 12) as f64 + 0.5) / 4_503_599_627_370_496.0
    }

    /// Inteiro uniforme em `[0, n)` sem viés (amostragem por rejeição); devolve 0 se `n == 0`.
    pub fn next_below(&mut self, n: u64) -> u64 {
        if n == 0 {
            return 0;
        }
        let threshold = n.wrapping_neg() % n;
        loop {
            let r = self.next_u64();
            if r >= threshold {
                return r % n;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vetor_de_referencia_semente_zero() {
        let mut r = SplitMix64::new(0);
        assert_eq!(r.next_u64(), 0xE220_A839_7B1D_CDAF);
    }

    #[test]
    fn mesma_semente_mesma_sequencia() {
        let mut a = SplitMix64::new(42);
        let mut b = SplitMix64::new(42);
        let mut c = SplitMix64::new(43);
        let va: Vec<u64> = (0..16).map(|_| a.next_u64()).collect();
        let vb: Vec<u64> = (0..16).map(|_| b.next_u64()).collect();
        let vc: Vec<u64> = (0..16).map(|_| c.next_u64()).collect();
        assert_eq!(va, vb);
        assert_ne!(va, vc);
        assert_eq!(a, b);
    }

    #[test]
    fn reais_ficam_nas_faixas_esperadas() {
        let mut r = SplitMix64::new(7);
        let mut soma = 0.0;
        for _ in 0..20_000 {
            let x = r.next_f64();
            assert!((0.0..1.0).contains(&x));
            let y = r.next_open01();
            assert!(y > 0.0 && y < 1.0);
            soma += x;
        }
        assert!((soma / 20_000.0 - 0.5).abs() < 0.02);
    }

    #[test]
    fn next_below_casos_de_borda_e_uniformidade() {
        let mut r = SplitMix64::new(1);
        assert_eq!(r.next_below(0), 0);
        assert_eq!(r.next_below(1), 0);
        let mut cont = [0u32; 10];
        for _ in 0..100_000 {
            let v = r.next_below(10);
            assert!(v < 10);
            cont[v as usize] += 1;
        }
        for c in cont {
            assert!((9_000..=11_000).contains(&c), "contagem {c}");
        }
        // n enorme (não potência de dois) continua dentro da faixa.
        for _ in 0..100 {
            assert!(r.next_below(u64::MAX - 1) < u64::MAX - 1);
        }
    }
}
