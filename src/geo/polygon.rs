//! Polígonos com buracos e ponto-em-polígono por lançamento de raio (ray casting).
//!
//! O teste é planar em graus (longitude como x, latitude como y), adequado para zonas
//! pequenas/médias. Polígonos que cruzam o antimeridiano não são suportados: divida-os
//! em dois. Pontos sobre a borda do exterior ou de um buraco contam como dentro do polígono.

use super::error::{GeoError, Result};
use super::point::{BoundingBox, Point};

/// Máximo de vértices por anel.
pub const MAX_RING_VERTICES: usize = 100_000;
/// Máximo de buracos por polígono.
pub const MAX_HOLES: usize = 10_000;

const EPS: f64 = 1e-12;

/// Posição de um ponto em relação a um anel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Location {
    /// Estritamente dentro.
    Inside,
    /// Sobre a borda.
    Boundary,
    /// Fora.
    Outside,
}

/// Polígono (côncavo permitido) com buracos opcionais.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Polygon {
    exterior: Vec<Point>,
    holes: Vec<Vec<Point>>,
    bbox: BoundingBox,
}

fn clean_ring(mut ring: Vec<Point>, what: &str) -> Result<Vec<Point>> {
    if ring.len() > MAX_RING_VERTICES + 1 {
        return Err(GeoError::InvalidPolygon(format!(
            "{what} excede {MAX_RING_VERTICES} vértices"
        )));
    }
    if ring.len() >= 2 && ring.first() == ring.last() {
        ring.pop();
    }
    if ring.len() < 3 {
        return Err(GeoError::InvalidPolygon(format!(
            "{what} precisa de ao menos 3 vértices distintos"
        )));
    }
    let area2: f64 = ring_area2(&ring);
    if area2.abs() < EPS {
        return Err(GeoError::InvalidPolygon(format!("{what} é degenerado")));
    }
    Ok(ring)
}

fn ring_area2(ring: &[Point]) -> f64 {
    let n = ring.len();
    (0..n)
        .map(|i| {
            let (a, b) = (ring[i], ring[(i + 1) % n]);
            a.lon() * b.lat() - b.lon() * a.lat()
        })
        .sum()
}

fn on_segment(a: &Point, b: &Point, p: &Point) -> bool {
    let cross =
        (b.lon() - a.lon()) * (p.lat() - a.lat()) - (b.lat() - a.lat()) * (p.lon() - a.lon());
    if cross.abs() > EPS {
        return false;
    }
    p.lon() >= a.lon().min(b.lon()) - EPS
        && p.lon() <= a.lon().max(b.lon()) + EPS
        && p.lat() >= a.lat().min(b.lat()) - EPS
        && p.lat() <= a.lat().max(b.lat()) + EPS
}

fn locate(ring: &[Point], p: &Point) -> Location {
    let n = ring.len();
    let mut inside = false;
    for i in 0..n {
        let (a, b) = (&ring[i], &ring[(i + 1) % n]);
        if on_segment(a, b, p) {
            return Location::Boundary;
        }
        if (a.lat() > p.lat()) != (b.lat() > p.lat()) {
            let x = a.lon() + (p.lat() - a.lat()) * (b.lon() - a.lon()) / (b.lat() - a.lat());
            if p.lon() < x {
                inside = !inside;
            }
        }
    }
    if inside {
        Location::Inside
    } else {
        Location::Outside
    }
}

impl Polygon {
    /// Cria um polígono. Anéis podem repetir o primeiro vértice no fim.
    pub fn new(exterior: Vec<Point>, holes: Vec<Vec<Point>>) -> Result<Self> {
        if holes.len() > MAX_HOLES {
            return Err(GeoError::InvalidPolygon(format!(
                "mais de {MAX_HOLES} buracos"
            )));
        }
        let exterior = clean_ring(exterior, "anel exterior")?;
        let holes = holes
            .into_iter()
            .map(|h| clean_ring(h, "buraco"))
            .collect::<Result<Vec<_>>>()?;
        let bbox = BoundingBox::new(
            exterior
                .iter()
                .map(|p| p.lat())
                .fold(f64::INFINITY, f64::min),
            exterior
                .iter()
                .map(|p| p.lat())
                .fold(f64::NEG_INFINITY, f64::max),
            exterior
                .iter()
                .map(|p| p.lon())
                .fold(f64::INFINITY, f64::min),
            exterior
                .iter()
                .map(|p| p.lon())
                .fold(f64::NEG_INFINITY, f64::max),
        )?;
        Ok(Self {
            exterior,
            holes,
            bbox,
        })
    }

    /// Atalho: polígono sem buracos a partir de pares `(lat, lon)`.
    pub fn from_lat_lon(coords: &[(f64, f64)]) -> Result<Self> {
        let ring = coords
            .iter()
            .map(|&(la, lo)| Point::new(la, lo))
            .collect::<Result<Vec<_>>>()?;
        Self::new(ring, Vec::new())
    }

    /// Adiciona um buraco já validado.
    pub fn with_hole(mut self, hole: Vec<Point>) -> Result<Self> {
        if self.holes.len() >= MAX_HOLES {
            return Err(GeoError::CapacityExceeded { limit: MAX_HOLES });
        }
        self.holes.push(clean_ring(hole, "buraco")?);
        Ok(self)
    }

    /// Vértices do anel exterior (sem repetir o primeiro).
    pub fn exterior(&self) -> &[Point] {
        &self.exterior
    }

    /// Número de buracos.
    pub fn hole_count(&self) -> usize {
        self.holes.len()
    }

    /// Caixa delimitadora do exterior.
    pub fn bbox(&self) -> &BoundingBox {
        &self.bbox
    }

    /// Posição do ponto em relação ao polígono (considerando buracos).
    pub fn locate(&self, p: &Point) -> Location {
        if !self.bbox.contains(p) {
            return Location::Outside;
        }
        match locate(&self.exterior, p) {
            Location::Outside => Location::Outside,
            Location::Boundary => Location::Boundary,
            Location::Inside => {
                for h in &self.holes {
                    match locate(h, p) {
                        Location::Inside => return Location::Outside,
                        Location::Boundary => return Location::Boundary,
                        Location::Outside => {}
                    }
                }
                Location::Inside
            }
        }
    }

    /// Verdadeiro se o ponto está dentro ou na borda.
    pub fn contains(&self, p: &Point) -> bool {
        self.locate(p) != Location::Outside
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(lat: f64, lon: f64) -> Point {
        Point::new(lat, lon).unwrap()
    }

    fn quadrado() -> Polygon {
        Polygon::from_lat_lon(&[(0.0, 0.0), (0.0, 10.0), (10.0, 10.0), (10.0, 0.0)]).unwrap()
    }

    #[test]
    fn quadrado_simples() {
        let q = quadrado();
        assert_eq!(q.locate(&p(5.0, 5.0)), Location::Inside);
        assert_eq!(q.locate(&p(11.0, 5.0)), Location::Outside);
        assert_eq!(q.locate(&p(5.0, -1.0)), Location::Outside);
        assert_eq!(q.locate(&p(0.0, 5.0)), Location::Boundary);
        assert_eq!(q.locate(&p(10.0, 10.0)), Location::Boundary);
        assert!(q.contains(&p(5.0, 10.0)));
        assert_eq!(q.exterior().len(), 4);
    }

    #[test]
    fn anel_fechado_e_invalidos() {
        let fechado =
            Polygon::from_lat_lon(&[(0.0, 0.0), (0.0, 1.0), (1.0, 1.0), (0.0, 0.0)]).unwrap();
        assert_eq!(fechado.exterior().len(), 3);
        assert!(Polygon::from_lat_lon(&[(0.0, 0.0), (1.0, 1.0)]).is_err());
        assert!(Polygon::from_lat_lon(&[(0.0, 0.0), (1.0, 1.0), (2.0, 2.0)]).is_err());
        assert!(Polygon::from_lat_lon(&[(0.0, 0.0), (95.0, 1.0), (2.0, 2.0)]).is_err());
        assert!(Polygon::new(Vec::new(), Vec::new()).is_err());
    }

    #[test]
    fn concavo_em_u() {
        // "U" aberto para cima: o vão central está fora.
        let u = Polygon::from_lat_lon(&[
            (0.0, 0.0),
            (0.0, 9.0),
            (9.0, 9.0),
            (9.0, 6.0),
            (3.0, 6.0),
            (3.0, 3.0),
            (9.0, 3.0),
            (9.0, 0.0),
        ])
        .unwrap();
        assert!(u.contains(&p(1.0, 4.5)));
        assert!(u.contains(&p(8.0, 1.0)));
        assert!(u.contains(&p(8.0, 8.0)));
        assert!(!u.contains(&p(6.0, 4.5)));
        assert!(!u.contains(&p(9.5, 4.5)));
    }

    #[test]
    fn buraco() {
        let furo = vec![p(4.0, 4.0), p(4.0, 6.0), p(6.0, 6.0), p(6.0, 4.0)];
        let q = quadrado().with_hole(furo).unwrap();
        assert_eq!(q.hole_count(), 1);
        assert_eq!(q.locate(&p(5.0, 5.0)), Location::Outside);
        assert_eq!(q.locate(&p(4.0, 5.0)), Location::Boundary);
        assert_eq!(q.locate(&p(2.0, 2.0)), Location::Inside);
        assert!(!q.contains(&p(5.5, 4.5)));
        assert!(q.with_hole(vec![p(1.0, 1.0)]).is_err());
    }

    #[test]
    fn raio_passando_por_vertice() {
        // losango: raio horizontal passa exatamente por vértices.
        let l = Polygon::from_lat_lon(&[(5.0, 0.0), (0.0, 5.0), (-5.0, 0.0), (0.0, -5.0)]).unwrap();
        assert!(l.contains(&p(0.0, 0.0)));
        assert!(l.contains(&p(0.0, 4.0)));
        assert!(!l.contains(&p(0.0, 6.0)));
        assert!(!l.contains(&p(5.0, 3.0)));
        assert_eq!(l.locate(&p(5.0, 0.0)), Location::Boundary);
    }

    #[test]
    fn limite_de_vertices() {
        let n = MAX_RING_VERTICES + 5;
        let anel: Vec<Point> = (0..n).map(|i| p(0.0, (i % 100) as f64 * 0.001)).collect();
        assert!(matches!(
            Polygon::new(anel, Vec::new()),
            Err(GeoError::InvalidPolygon(_))
        ));
    }

    #[test]
    fn bbox_do_poligono() {
        let q = quadrado();
        assert_eq!(q.bbox().min_lat(), 0.0);
        assert_eq!(q.bbox().east(), 10.0);
    }
}
