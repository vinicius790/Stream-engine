//! Geohash: codificação, decodificação, caixa da célula, 8 vizinhos e cobertura de bbox.
//!
//! Os vizinhos são calculados geometricamente a partir do centro da célula, o que
//! trata corretamente o antimeridiano (a longitude dá a volta) e os polos (não existe
//! vizinho ao norte da faixa polar superior nem ao sul da inferior: retorna `None`).

use super::error::{GeoError, Result};
use super::point::{normalize_lon, BoundingBox, Point};

const BASE32: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";

/// Precisão máxima suportada (caracteres).
pub const MAX_PRECISION: usize = 12;

/// Direção de um vizinho, na ordem usada por [`neighbors`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Direction {
    /// Norte.
    N,
    /// Nordeste.
    NE,
    /// Leste.
    E,
    /// Sudeste.
    SE,
    /// Sul.
    S,
    /// Sudoeste.
    SW,
    /// Oeste.
    W,
    /// Noroeste.
    NW,
}

impl Direction {
    /// Todas as direções, em ordem horária a partir do norte.
    pub const ALL: [Direction; 8] = [
        Direction::N,
        Direction::NE,
        Direction::E,
        Direction::SE,
        Direction::S,
        Direction::SW,
        Direction::W,
        Direction::NW,
    ];

    /// Deslocamento `(linhas_lat, colunas_lon)` unitário.
    fn delta(self) -> (f64, f64) {
        match self {
            Direction::N => (1.0, 0.0),
            Direction::NE => (1.0, 1.0),
            Direction::E => (0.0, 1.0),
            Direction::SE => (-1.0, 1.0),
            Direction::S => (-1.0, 0.0),
            Direction::SW => (-1.0, -1.0),
            Direction::W => (0.0, -1.0),
            Direction::NW => (1.0, -1.0),
        }
    }
}

/// Resultado da decodificação: centro da célula e erro (meia-largura) em graus.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Decoded {
    /// Centro da célula.
    pub center: Point,
    /// Meia altura da célula, em graus de latitude.
    pub lat_error: f64,
    /// Meia largura da célula, em graus de longitude.
    pub lon_error: f64,
}

/// Codifica um ponto em geohash com `precision` caracteres (`1..=12`).
pub fn encode(p: Point, precision: usize) -> Result<String> {
    if precision == 0 || precision > MAX_PRECISION {
        return Err(GeoError::InvalidPrecision(precision));
    }
    let (mut lat_lo, mut lat_hi, mut lon_lo, mut lon_hi) = (-90.0, 90.0, -180.0, 180.0);
    let mut out = String::with_capacity(precision);
    let mut even = true;
    let mut bit = 0u8;
    let mut idx = 0usize;
    while out.len() < precision {
        idx <<= 1;
        if even {
            let mid = (lon_lo + lon_hi) / 2.0;
            if p.lon() >= mid {
                idx |= 1;
                lon_lo = mid;
            } else {
                lon_hi = mid;
            }
        } else {
            let mid = (lat_lo + lat_hi) / 2.0;
            if p.lat() >= mid {
                idx |= 1;
                lat_lo = mid;
            } else {
                lat_hi = mid;
            }
        }
        even = !even;
        bit += 1;
        if bit == 5 {
            out.push(BASE32[idx] as char);
            bit = 0;
            idx = 0;
        }
    }
    Ok(out)
}

/// Caixa da célula de um geohash.
pub fn decode_bbox(hash: &str) -> Result<BoundingBox> {
    if hash.is_empty() || hash.len() > MAX_PRECISION {
        return Err(GeoError::InvalidGeohash(hash.to_string()));
    }
    let (mut lat_lo, mut lat_hi, mut lon_lo, mut lon_hi) = (-90.0, 90.0, -180.0, 180.0);
    let mut even = true;
    for ch in hash.bytes() {
        let idx = BASE32
            .iter()
            .position(|&c| c == ch.to_ascii_lowercase())
            .ok_or_else(|| GeoError::InvalidGeohash(hash.to_string()))?;
        for shift in (0..5).rev() {
            let bit = (idx >> shift) & 1;
            if even {
                let mid = (lon_lo + lon_hi) / 2.0;
                if bit == 1 {
                    lon_lo = mid;
                } else {
                    lon_hi = mid;
                }
            } else {
                let mid = (lat_lo + lat_hi) / 2.0;
                if bit == 1 {
                    lat_lo = mid;
                } else {
                    lat_hi = mid;
                }
            }
            even = !even;
        }
    }
    BoundingBox::new(lat_lo, lat_hi, lon_lo, lon_hi)
}

/// Decodifica um geohash em centro e erros.
pub fn decode(hash: &str) -> Result<Decoded> {
    let b = decode_bbox(hash)?;
    let center = Point::new(
        (b.min_lat() + b.max_lat()) / 2.0,
        (b.west() + b.east()) / 2.0,
    )?;
    Ok(Decoded {
        center,
        lat_error: b.height_deg() / 2.0,
        lon_error: b.width_deg() / 2.0,
    })
}

/// Vizinho de `hash` na direção `dir`; `None` além de um polo.
pub fn neighbor(hash: &str, dir: Direction) -> Result<Option<String>> {
    let b = decode_bbox(hash)?;
    let (h, w) = (b.height_deg(), b.width_deg());
    let (clat, clon) = (
        (b.min_lat() + b.max_lat()) / 2.0,
        (b.west() + b.east()) / 2.0,
    );
    let (dy, dx) = dir.delta();
    let lat = clat + dy * h;
    if !(-90.0..=90.0).contains(&lat) {
        return Ok(None);
    }
    let lon = normalize_lon(clon + dx * w);
    let p = Point::new(lat, lon)?;
    encode(p, hash.len()).map(Some)
}

/// Os 8 vizinhos na ordem de [`Direction::ALL`] (N, NE, E, SE, S, SW, W, NW).
///
/// Nas faixas polares, as direções que sairiam do globo são `None`.
pub fn neighbors(hash: &str) -> Result<[Option<String>; 8]> {
    decode_bbox(hash)?;
    let mut out: [Option<String>; 8] = Default::default();
    for (slot, dir) in out.iter_mut().zip(Direction::ALL) {
        *slot = neighbor(hash, dir)?;
    }
    Ok(out)
}

/// Lista (ordenada, sem repetição) de células de `precision` que cobrem `bbox`.
///
/// Falha com [`GeoError::CapacityExceeded`] se mais de `max_cells` células seriam geradas.
pub fn cover_bbox(bbox: &BoundingBox, precision: usize, max_cells: usize) -> Result<Vec<String>> {
    if precision == 0 || precision > MAX_PRECISION {
        return Err(GeoError::InvalidPrecision(precision));
    }
    let total = 5 * precision as i32;
    let lat_bits = total / 2;
    let lon_bits = total - lat_bits;
    let nrows = 2f64.powi(lat_bits);
    let ncols = 2f64.powi(lon_bits);
    let (h, w) = (180.0 / nrows, 360.0 / ncols);
    let r0 = (((bbox.min_lat() + 90.0) / h).floor()).clamp(0.0, nrows - 1.0);
    let r1 = (((bbox.max_lat() + 90.0) / h).floor()).clamp(0.0, nrows - 1.0);
    let mut ranges = Vec::new();
    let mut count: usize = 0;
    for (a, b) in bbox.segments() {
        let c0 = (((a + 180.0) / w).floor()).clamp(0.0, ncols - 1.0);
        let c1 = (((b + 180.0) / w).floor()).clamp(0.0, ncols - 1.0);
        let cells = ((r1 - r0 + 1.0) * (c1 - c0 + 1.0)).min(usize::MAX as f64) as usize;
        count = count.saturating_add(cells);
        if count > max_cells {
            return Err(GeoError::CapacityExceeded { limit: max_cells });
        }
        ranges.push((c0 as u64, c1 as u64));
    }
    let mut out = Vec::with_capacity(count);
    for r in (r0 as u64)..=(r1 as u64) {
        let lat = -90.0 + (r as f64 + 0.5) * h;
        for &(c0, c1) in &ranges {
            for c in c0..=c1 {
                let lon = -180.0 + (c as f64 + 0.5) * w;
                out.push(encode(Point::new(lat, lon)?, precision)?);
            }
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(lat: f64, lon: f64) -> Point {
        Point::new(lat, lon).unwrap()
    }

    #[test]
    fn codifica_valores_conhecidos() {
        assert_eq!(encode(p(57.64911, 10.40744), 11).unwrap(), "u4pruydqqvj");
        assert_eq!(encode(p(42.605, -5.603), 5).unwrap(), "ezs42");
        assert_eq!(encode(p(0.0, 0.0), 1).unwrap(), "s");
    }

    #[test]
    fn precisao_invalida() {
        assert_eq!(encode(p(0.0, 0.0), 0), Err(GeoError::InvalidPrecision(0)));
        assert_eq!(encode(p(0.0, 0.0), 13), Err(GeoError::InvalidPrecision(13)));
        assert!(cover_bbox(&BoundingBox::default(), 0, 10).is_err());
    }

    #[test]
    fn decodifica_e_recodifica() {
        let d = decode("ezs42").unwrap();
        assert!((d.center.lat() - 42.605).abs() < d.lat_error + 1e-9);
        assert!((d.center.lon() + 5.603).abs() < d.lon_error + 1e-9);
        for prec in 1..=MAX_PRECISION {
            let h = encode(p(-23.5505, -46.6333), prec).unwrap();
            assert_eq!(h.len(), prec);
            let c = decode(&h).unwrap().center;
            assert_eq!(encode(c, prec).unwrap(), h);
            assert!(decode_bbox(&h).unwrap().contains(&p(-23.5505, -46.6333)));
        }
    }

    #[test]
    fn decodifica_rejeita_invalidos() {
        assert!(decode("").is_err());
        assert!(decode("abc!").is_err());
        assert!(decode("a").is_err()); // 'a' não está no alfabeto
        assert!(decode("0123456789bcd").is_err());
        assert!(decode("EZS42").is_ok());
    }

    #[test]
    fn cantos_do_globo() {
        let a = encode(p(90.0, 180.0), 6).unwrap();
        let b = encode(p(-90.0, -180.0), 6).unwrap();
        assert_eq!(a, "zzzzzz");
        assert_eq!(b, "000000");
        assert!(decode_bbox(&a).unwrap().contains(&p(90.0, 180.0)));
    }

    #[test]
    fn vizinhos_no_meio() {
        let h = encode(p(-23.5505, -46.6333), 6).unwrap();
        let n = neighbors(&h).unwrap();
        assert!(n.iter().all(Option::is_some));
        let cell = decode_bbox(&h).unwrap();
        let c = decode(&h).unwrap();
        let norte = n[0].as_ref().unwrap();
        let nc = decode(norte).unwrap().center;
        assert!((nc.lat() - (c.center.lat() + cell.height_deg())).abs() < 1e-9);
        assert!((nc.lon() - c.center.lon()).abs() < 1e-9);
        // todos distintos e distintos da própria célula
        let mut todos: Vec<String> = n.iter().flatten().cloned().collect();
        todos.push(h.clone());
        todos.sort();
        todos.dedup();
        assert_eq!(todos.len(), 9);
        // simetria: o sul do norte é a própria célula
        assert_eq!(neighbor(norte, Direction::S).unwrap().unwrap(), h);
    }

    #[test]
    fn vizinhos_no_antimeridiano() {
        let h = encode(p(10.0, 179.99), 5).unwrap();
        let leste = neighbor(&h, Direction::E).unwrap().unwrap();
        let c = decode(&leste).unwrap().center;
        assert!(c.lon() < -179.0, "deveria dar a volta, lon={}", c.lon());
        assert_eq!(neighbor(&leste, Direction::W).unwrap().unwrap(), h);
        let h2 = encode(p(10.0, -179.99), 5).unwrap();
        let oeste = neighbor(&h2, Direction::W).unwrap().unwrap();
        assert!(decode(&oeste).unwrap().center.lon() > 179.0);
        let n = neighbors(&h).unwrap();
        assert!(n.iter().all(Option::is_some));
    }

    #[test]
    fn vizinhos_nos_polos() {
        let norte = encode(p(89.99, 10.0), 4).unwrap();
        let n = neighbors(&norte).unwrap();
        assert!(n[0].is_none() && n[1].is_none() && n[7].is_none());
        assert!(n[2].is_some() && n[4].is_some() && n[6].is_some());
        let sul = encode(p(-89.99, 10.0), 4).unwrap();
        let s = neighbors(&sul).unwrap();
        assert!(s[3].is_none() && s[4].is_none() && s[5].is_none());
        assert!(s[0].is_some() && s[2].is_some());
        // precisão 1 também funciona (colunas dão a volta)
        let z = neighbors("z").unwrap();
        assert!(z[2].is_some());
        assert!(neighbors("").is_err());
    }

    #[test]
    fn cobertura_de_bbox() {
        let b = BoundingBox::new(-23.56, -23.54, -46.64, -46.62).unwrap();
        let cells = cover_bbox(&b, 6, 1000).unwrap();
        assert!(!cells.is_empty());
        for pt in [p(-23.55, -46.63), p(-23.56, -46.64), p(-23.54, -46.62)] {
            assert!(cells.contains(&encode(pt, 6).unwrap()));
        }
        let mut ord = cells.clone();
        ord.sort();
        ord.dedup();
        assert_eq!(ord, cells);
        assert!(matches!(
            cover_bbox(&b, 9, 10),
            Err(GeoError::CapacityExceeded { limit: 10 })
        ));
    }

    #[test]
    fn cobertura_cruzando_antimeridiano() {
        let b = BoundingBox::new(-1.0, 1.0, 179.0, -179.0).unwrap();
        let cells = cover_bbox(&b, 3, 10_000).unwrap();
        assert!(cells.contains(&encode(p(0.0, 179.5), 3).unwrap()));
        assert!(cells.contains(&encode(p(0.0, -179.5), 3).unwrap()));
        assert!(!cells.contains(&encode(p(0.0, 0.0), 3).unwrap()));
    }
}
