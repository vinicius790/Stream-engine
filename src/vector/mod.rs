//! Busca vetorial em streaming.
//!
//! Este módulo oferece:
//!
//! - [`Metric`]: métricas de distância (cosseno, L2, produto interno) com
//!   verificação de dimensão e rejeição de `NaN`/infinitos;
//! - [`FlatIndex`]: índice exato por força bruta (referência de corretude);
//! - [`Hnsw`]: índice aproximado HNSW com nível determinístico (PRNG com
//!   semente), heurística de seleção de vizinhos, remoção por *tombstones* com
//!   compactação periódica e teto de capacidade;
//! - [`KnnJoin`]: *join* kNN de fluxo — para cada evento de consulta devolve
//!   os top-k vizinhos do índice.
//!
//! Todas as distâncias seguem a convenção "menor é mais próximo".
//!
//! ```text
//! let mut idx = Hnsw::new(HnswConfig { dim: 4, ..HnswConfig::default() })?;
//! idx.insert(1, &[1.0, 0.0, 0.0, 0.0])?;
//! let vizinhos = idx.search(&[0.9, 0.1, 0.0, 0.0], 1)?;
//! ```

mod error;
mod flat;
mod hnsw;
mod join;
mod metric;

pub use error::{Result, VectorError};
pub use flat::FlatIndex;
pub use hnsw::{Hnsw, HnswConfig};
pub use join::{JoinStats, JoinedEvent, KnnJoin, KnnJoinIter, QueryEvent};
pub use metric::{validate_vector, Metric, Neighbor, VectorIndex};
