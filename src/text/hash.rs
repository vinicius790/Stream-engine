//! Primitivas de hash de 64 bits determinísticas e com semente.
//!
//! Não usam `std::hash::RandomState`: o resultado é estável entre execuções,
//! plataformas e versões, requisito para assinaturas MinHash/SimHash
//! reprodutíveis.

/// Incremento de ouro usado pelo SplitMix64.
pub(super) const GOLDEN: u64 = 0x9e37_79b9_7f4a_7c15;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Finalizador do SplitMix64: bijeção de `u64` com forte avalanche.
///
/// Por ser bijetora, `x -> mix64(x ^ sal)` é uma permutação de `u64`, base da
/// família de hashes do MinHash.
pub fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Próximo valor do gerador SplitMix64 (avança `state`).
pub(super) fn splitmix_next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(GOLDEN);
    mix64(*state)
}

/// Hash de 64 bits de uma sequência de bytes com semente (FNV-1a + finalizador).
pub fn hash_bytes(data: &[u8], seed: u64) -> u64 {
    let mut h = FNV_OFFSET ^ mix64(seed);
    for &b in data {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    mix64(h ^ (data.len() as u64))
}

/// Hash de 64 bits de uma `&str` com semente.
pub fn hash_str(s: &str, seed: u64) -> u64 {
    hash_bytes(s.as_bytes(), seed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_e_deterministico() {
        assert_eq!(hash_str("gato", 7), hash_str("gato", 7));
        assert_eq!(hash_str("gato", 7), hash_bytes("gato".as_bytes(), 7));
    }

    #[test]
    fn semente_e_conteudo_alteram_o_hash() {
        assert_ne!(hash_str("gato", 1), hash_str("gato", 2));
        assert_ne!(hash_str("gato", 1), hash_str("gatos", 1));
        assert_ne!(hash_str("", 1), hash_str("\0", 1));
    }

    #[test]
    fn avalanche_em_um_bit() {
        let d = (hash_str("a", 3) ^ hash_str("b", 3)).count_ones();
        assert!((8..=56).contains(&d), "distância {d}");
    }

    #[test]
    fn mix64_e_injetora_em_amostra() {
        let mut vistos = std::collections::BTreeSet::new();
        for i in 1..2000u64 {
            assert!(vistos.insert(mix64(i)));
        }
    }

    #[test]
    fn splitmix_avanca_o_estado() {
        let mut s = 5u64;
        let a = splitmix_next(&mut s);
        let b = splitmix_next(&mut s);
        assert_ne!(a, b);
        let mut s2 = 5u64;
        assert_eq!(splitmix_next(&mut s2), a);
    }
}
