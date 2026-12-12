//! Módulo `geo`: primitivas geoespaciais para processamento de fluxos.
//!
//! Inclui pontos validados, distância de haversine e rumo inicial, geohash
//! (codificação, decodificação, bbox e vizinhos), caixas delimitadoras (inclusive
//! cruzando o antimeridiano), ponto-em-polígono com buracos, geofencing com
//! eventos de entrada/saída por entidade, índice de grade uniforme, junção
//! espacial de fluxos e estatísticas de trajetória com rejeição de outliers.
//!
//! ```text
//! use stream_engine::geo::{Point, Geofence, Polygon};
//! let p = Point::new(-23.55, -46.63)?;
//! let mut gf = Geofence::default();
//! gf.add_zone("centro", Polygon::from_lat_lon(&[(-23.5, -46.7), (-23.5, -46.6), (-23.6, -46.6)])?)?;
//! let eventos = gf.update("caminhao-1", p)?;
//! ```

pub mod error;
pub mod geofence;
pub mod geohash;
pub mod index;
pub mod point;
pub mod polygon;
pub mod trajectory;

pub use error::{GeoError, Result};
pub use geofence::{GeoEvent, GeoEventKind, Geofence};
pub use geohash::{Decoded, Direction};
pub use index::{GridIndex, JoinedPair, Neighbor, SpatialJoin};
pub use point::{BoundingBox, Point, EARTH_RADIUS_M};
pub use polygon::{Location, Polygon};
pub use trajectory::{
    Fix, PushOutcome, Stop, TrajectoryAnalyzer, TrajectoryConfig, TrajectoryStats,
};
