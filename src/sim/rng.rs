//! PRNG determinístico: splitmix64 para semear e xoshiro256** como gerador.

/// Gerador splitmix64, usado para expandir uma semente de 64 bits.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Cria o gerador com a semente dada.
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Próximo valor de 64 bits.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// Gerador xoshiro256** (estado de 256 bits) usado por toda a simulação.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimRng {
    s: [u64; 4],
}

impl Default for SimRng {
    fn default() -> Self {
        Self::new(0)
    }
}

impl SimRng {
    /// Cria o gerador a partir de uma semente (expandida por splitmix64).
    pub fn new(seed: u64) -> Self {
        let mut sm = SplitMix64::new(seed);
        let mut s = [sm.next_u64(), sm.next_u64(), sm.next_u64(), sm.next_u64()];
        if s.iter().all(|&x| x == 0) {
            s[0] = 1;
        }
        Self { s }
    }

    /// Estado interno atual (útil para diagnóstico).
    pub fn state(&self) -> [u64; 4] {
        self.s
    }

    /// Próximo valor de 64 bits (xoshiro256**).
    pub fn next_u64(&mut self) -> u64 {
        let result = self.s[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = self.s[1] << 17;
        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];
        self.s[2] ^= t;
        self.s[3] = self.s[3].rotate_left(45);
        result
    }

    /// Valor uniforme em `[0, n)` (sem viés); retorna 0 se `n == 0`.
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            return 0;
        }
        let limit = u64::MAX - (u64::MAX % n);
        loop {
            let x = self.next_u64();
            if x < limit {
                return x % n;
            }
        }
    }

    /// Valor uniforme em `[lo, hi)`; retorna `lo` se o intervalo for vazio.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            return lo;
        }
        lo + self.below(hi - lo)
    }

    /// Sorteia verdadeiro com probabilidade `ppm` partes por milhão.
    pub fn chance_ppm(&mut self, ppm: u32) -> bool {
        if ppm == 0 {
            return false;
        }
        if ppm >= 1_000_000 {
            return true;
        }
        self.below(1_000_000) < u64::from(ppm)
    }

    /// Embaralha a fatia (Fisher-Yates).
    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        let n = items.len();
        for i in (1..n).rev() {
            let j = self.below((i + 1) as u64) as usize;
            items.swap(i, j);
        }
    }

    /// Cria um gerador filho independente, determinístico a partir deste.
    pub fn fork(&mut self) -> SimRng {
        SimRng::new(self.next_u64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitmix_vetor_conhecido() {
        let mut sm = SplitMix64::new(0);
        assert_eq!(sm.next_u64(), 0xE220_A839_7B1D_CDAF);
    }

    #[test]
    fn mesma_semente_mesma_sequencia() {
        let mut a = SimRng::new(7);
        let mut b = SimRng::new(7);
        for _ in 0..100 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
        let mut c = SimRng::new(8);
        assert_ne!(SimRng::new(7).next_u64(), c.next_u64());
    }

    #[test]
    fn below_e_range_respeitam_limites() {
        let mut r = SimRng::new(1);
        assert_eq!(r.below(0), 0);
        assert_eq!(r.below(1), 0);
        for _ in 0..1000 {
            assert!(r.below(10) < 10);
            let v = r.range(5, 8);
            assert!((5..8).contains(&v));
        }
        assert_eq!(r.range(9, 9), 9);
        assert_eq!(r.range(9, 3), 9);
    }

    #[test]
    fn chance_extremos() {
        let mut r = SimRng::new(2);
        let before = r.state();
        assert!(!r.chance_ppm(0));
        assert_eq!(before, r.state());
        assert!(r.chance_ppm(1_000_000));
        let hits = (0..10_000).filter(|_| r.chance_ppm(500_000)).count();
        assert!((4000..6000).contains(&hits));
    }

    #[test]
    fn shuffle_preserva_elementos() {
        let mut r = SimRng::new(3);
        let mut v: Vec<u32> = (0..50).collect();
        r.shuffle(&mut v);
        let mut sorted = v.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (0..50).collect::<Vec<_>>());
        assert_ne!(v, sorted);
        let mut vazio: Vec<u8> = Vec::new();
        r.shuffle(&mut vazio);
    }

    #[test]
    fn fork_e_deterministico() {
        let mut a = SimRng::new(5);
        let mut b = SimRng::new(5);
        assert_eq!(a.fork(), b.fork());
        assert_eq!(a, b);
    }
}
