//! Erros do módulo `geo`.

use thiserror::Error;

/// Erros possíveis nas operações geoespaciais.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum GeoError {
    /// Latitude fora de `[-90, 90]` ou não finita.
    #[error("latitude inválida: {0}")]
    InvalidLatitude(f64),
    /// Longitude fora de `[-180, 180]` ou não finita.
    #[error("longitude inválida: {0}")]
    InvalidLongitude(f64),
    /// Geohash vazio, longo demais ou com caractere fora do alfabeto base32.
    #[error("geohash inválido: {0:?}")]
    InvalidGeohash(String),
    /// Precisão de geohash fora de `1..=12`.
    #[error("precisão de geohash inválida: {0}")]
    InvalidPrecision(usize),
    /// Polígono mal formado (poucos vértices, degenerado, grande demais).
    #[error("polígono inválido: {0}")]
    InvalidPolygon(String),
    /// Parâmetro numérico ou de configuração inválido.
    #[error("parâmetro inválido: {0}")]
    InvalidParameter(String),
    /// Limite de capacidade configurado foi excedido.
    #[error("limite de capacidade excedido: {limit}")]
    CapacityExceeded {
        /// Limite configurado.
        limit: usize,
    },
    /// Identificador duplicado (por exemplo, zona já registrada).
    #[error("identificador duplicado: {0}")]
    Duplicate(String),
}

/// Alias de resultado do módulo `geo`.
pub type Result<T> = std::result::Result<T, GeoError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mensagens_em_portugues() {
        assert!(GeoError::InvalidLatitude(91.0)
            .to_string()
            .contains("latitude"));
        assert!(GeoError::CapacityExceeded { limit: 3 }
            .to_string()
            .contains('3'));
        assert_eq!(GeoError::InvalidPrecision(0), GeoError::InvalidPrecision(0));
        assert_ne!(
            GeoError::Duplicate("a".into()),
            GeoError::Duplicate("b".into())
        );
    }
}
