//! Ponto geográfico validado, distância de haversine, rumo e caixas delimitadoras.

use super::error::{GeoError, Result};

/// Raio médio da Terra em metros (IUGG).
pub const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// Normaliza uma longitude para `[-180, 180)`.
pub fn normalize_lon(lon: f64) -> f64 {
    (lon + 180.0).rem_euclid(360.0) - 180.0
}

/// Ponto geográfico com latitude em `[-90, 90]` e longitude em `[-180, 180]`.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Point {
    lat: f64,
    lon: f64,
}

impl Point {
    /// Cria um ponto validando as faixas de latitude e longitude.
    pub fn new(lat: f64, lon: f64) -> Result<Self> {
        if !lat.is_finite() || !(-90.0..=90.0).contains(&lat) {
            return Err(GeoError::InvalidLatitude(lat));
        }
        if !lon.is_finite() || !(-180.0..=180.0).contains(&lon) {
            return Err(GeoError::InvalidLongitude(lon));
        }
        Ok(Self { lat, lon })
    }

    /// Latitude em graus.
    pub fn lat(&self) -> f64 {
        self.lat
    }

    /// Longitude em graus.
    pub fn lon(&self) -> f64 {
        self.lon
    }

    /// Distância de grande círculo (haversine) até `other`, em metros.
    pub fn distance_m(&self, other: &Point) -> f64 {
        haversine_m(self, other)
    }

    /// Rumo inicial até `other`, em graus no intervalo `[0, 360)`.
    pub fn bearing_deg(&self, other: &Point) -> f64 {
        initial_bearing_deg(self, other)
    }

    /// Ponto de destino ao percorrer `distance_m` metros com rumo inicial `bearing_deg`.
    pub fn destination(&self, bearing_deg: f64, distance_m: f64) -> Result<Point> {
        if !bearing_deg.is_finite() || !distance_m.is_finite() || distance_m < 0.0 {
            return Err(GeoError::InvalidParameter(
                "rumo/distância devem ser finitos e distância >= 0".into(),
            ));
        }
        let d = distance_m / EARTH_RADIUS_M;
        let th = bearing_deg.to_radians();
        let p1 = self.lat.to_radians();
        let l1 = self.lon.to_radians();
        let sin_p2 = (p1.sin() * d.cos() + p1.cos() * d.sin() * th.cos()).clamp(-1.0, 1.0);
        let p2 = sin_p2.asin();
        let l2 = l1 + (th.sin() * d.sin() * p1.cos()).atan2(d.cos() - p1.sin() * sin_p2);
        Point::new(
            p2.to_degrees().clamp(-90.0, 90.0),
            normalize_lon(l2.to_degrees()),
        )
    }

    /// Vetor unitário 3D (usado para médias seguras no antimeridiano e nos polos).
    pub(super) fn to_xyz(self) -> [f64; 3] {
        let (p, l) = (self.lat.to_radians(), self.lon.to_radians());
        [p.cos() * l.cos(), p.cos() * l.sin(), p.sin()]
    }

    /// Reconstrói um ponto a partir de um vetor 3D (não necessariamente unitário).
    pub(super) fn from_xyz(v: [f64; 3]) -> Point {
        let h = v[0].hypot(v[1]);
        if h == 0.0 && v[2] == 0.0 {
            return Point::default();
        }
        let lat = v[2].atan2(h).to_degrees().clamp(-90.0, 90.0);
        let lon = if h == 0.0 {
            0.0
        } else {
            v[1].atan2(v[0]).to_degrees().clamp(-180.0, 180.0)
        };
        Point { lat, lon }
    }
}

/// Distância haversine entre dois pontos, em metros.
pub fn haversine_m(a: &Point, b: &Point) -> f64 {
    let p1 = a.lat.to_radians();
    let p2 = b.lat.to_radians();
    let dphi = (b.lat - a.lat).to_radians();
    let dl = (b.lon - a.lon).to_radians();
    let h = (dphi / 2.0).sin().powi(2) + p1.cos() * p2.cos() * (dl / 2.0).sin().powi(2);
    2.0 * EARTH_RADIUS_M * h.clamp(0.0, 1.0).sqrt().asin()
}

/// Rumo inicial de `a` para `b`, em graus `[0, 360)`. Pontos idênticos resultam em 0.
pub fn initial_bearing_deg(a: &Point, b: &Point) -> f64 {
    let p1 = a.lat.to_radians();
    let p2 = b.lat.to_radians();
    let dl = (b.lon - a.lon).to_radians();
    let y = dl.sin() * p2.cos();
    let x = p1.cos() * p2.sin() - p1.sin() * p2.cos() * dl.cos();
    let r = y.atan2(x).to_degrees().rem_euclid(360.0);
    if r >= 360.0 {
        0.0
    } else {
        r
    }
}

/// Caixa delimitadora. Se `west > east`, a caixa cruza o antimeridiano.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct BoundingBox {
    min_lat: f64,
    max_lat: f64,
    west: f64,
    east: f64,
}

impl BoundingBox {
    /// Cria uma caixa; `west > east` significa que cruza o antimeridiano.
    pub fn new(min_lat: f64, max_lat: f64, west: f64, east: f64) -> Result<Self> {
        Point::new(min_lat, west)?;
        Point::new(max_lat, east)?;
        if min_lat > max_lat {
            return Err(GeoError::InvalidParameter(
                "min_lat deve ser <= max_lat".into(),
            ));
        }
        Ok(Self {
            min_lat,
            max_lat,
            west,
            east,
        })
    }

    /// Caixa mínima que contém todos os pontos (escolhe o menor arco de longitude).
    pub fn from_points(points: &[Point]) -> Result<Self> {
        if points.is_empty() {
            return Err(GeoError::InvalidParameter("lista de pontos vazia".into()));
        }
        let mut min_lat = f64::INFINITY;
        let mut max_lat = f64::NEG_INFINITY;
        let mut lons: Vec<f64> = Vec::with_capacity(points.len());
        for p in points {
            min_lat = min_lat.min(p.lat);
            max_lat = max_lat.max(p.lat);
            lons.push(p.lon);
        }
        lons.sort_by(f64::total_cmp);
        lons.dedup();
        let n = lons.len();
        let wrap_gap = lons[0] + 360.0 - lons[n - 1];
        let mut best_gap = 0.0;
        let mut best_i = None;
        for i in 0..n - 1 {
            let g = lons[i + 1] - lons[i];
            if g > best_gap {
                best_gap = g;
                best_i = Some(i);
            }
        }
        let (west, east) = match best_i {
            Some(i) if best_gap > wrap_gap => (lons[i + 1], lons[i]),
            _ => (lons[0], lons[n - 1]),
        };
        Self::new(min_lat, max_lat, west, east)
    }

    /// Caixa que envolve o círculo de `radius_m` metros ao redor de `center`.
    pub fn around(center: &Point, radius_m: f64) -> Result<Self> {
        if !radius_m.is_finite() || radius_m < 0.0 {
            return Err(GeoError::InvalidParameter(
                "raio deve ser finito e >= 0".into(),
            ));
        }
        let delta = radius_m / EARTH_RADIUS_M;
        if delta >= std::f64::consts::PI {
            return Self::new(-90.0, 90.0, -180.0, 180.0);
        }
        let dlat = delta.to_degrees();
        let lo = center.lat - dlat;
        let hi = center.lat + dlat;
        if lo <= -90.0 || hi >= 90.0 {
            return Self::new(lo.max(-90.0), hi.min(90.0), -180.0, 180.0);
        }
        let s = delta.sin() / center.lat.to_radians().cos();
        if s >= 1.0 {
            return Self::new(lo, hi, -180.0, 180.0);
        }
        let dlon = s.asin().to_degrees();
        Self::new(
            lo,
            hi,
            normalize_lon(center.lon - dlon),
            normalize_lon(center.lon + dlon),
        )
    }

    /// Latitude mínima.
    pub fn min_lat(&self) -> f64 {
        self.min_lat
    }

    /// Latitude máxima.
    pub fn max_lat(&self) -> f64 {
        self.max_lat
    }

    /// Borda oeste (longitude).
    pub fn west(&self) -> f64 {
        self.west
    }

    /// Borda leste (longitude).
    pub fn east(&self) -> f64 {
        self.east
    }

    /// Indica se a caixa cruza o antimeridiano.
    pub fn crosses_antimeridian(&self) -> bool {
        self.west > self.east
    }

    /// Largura em graus de longitude.
    pub fn width_deg(&self) -> f64 {
        if self.crosses_antimeridian() {
            self.east - self.west + 360.0
        } else {
            self.east - self.west
        }
    }

    /// Altura em graus de latitude.
    pub fn height_deg(&self) -> f64 {
        self.max_lat - self.min_lat
    }

    /// Faixas de longitude sem cruzamento que compõem a caixa (1 ou 2).
    pub fn segments(&self) -> Vec<(f64, f64)> {
        if self.crosses_antimeridian() {
            vec![(self.west, 180.0), (-180.0, self.east)]
        } else {
            vec![(self.west, self.east)]
        }
    }

    fn lon_in(&self, lon: f64) -> bool {
        let alias = if lon == 180.0 {
            Some(-180.0)
        } else if lon == -180.0 {
            Some(180.0)
        } else {
            None
        };
        self.segments()
            .iter()
            .any(|&(a, b)| (lon >= a && lon <= b) || alias.is_some_and(|l| l >= a && l <= b))
    }

    /// Verifica se o ponto está dentro da caixa (bordas inclusas).
    pub fn contains(&self, p: &Point) -> bool {
        p.lat >= self.min_lat && p.lat <= self.max_lat && self.lon_in(p.lon)
    }

    /// Verifica se duas caixas se intersectam (bordas inclusas).
    pub fn intersects(&self, other: &BoundingBox) -> bool {
        if self.max_lat < other.min_lat || other.max_lat < self.min_lat {
            return false;
        }
        let mine = self.segments();
        other
            .segments()
            .iter()
            .any(|&(c, d)| mine.iter().any(|&(a, b)| a <= d && c <= b))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(lat: f64, lon: f64) -> Point {
        Point::new(lat, lon).unwrap()
    }

    #[test]
    fn valida_faixas() {
        assert!(Point::new(90.0, 180.0).is_ok());
        assert!(Point::new(-90.0, -180.0).is_ok());
        assert_eq!(Point::new(90.1, 0.0), Err(GeoError::InvalidLatitude(90.1)));
        assert!(matches!(
            Point::new(0.0, 180.5),
            Err(GeoError::InvalidLongitude(_))
        ));
        assert!(Point::new(f64::NAN, 0.0).is_err());
        assert!(Point::new(0.0, f64::INFINITY).is_err());
    }

    #[test]
    fn haversine_valores_conhecidos() {
        let d = p(0.0, 0.0).distance_m(&p(0.0, 1.0));
        assert!((d - 111_195.08).abs() < 5.0);
        let londres = p(51.5074, -0.1278);
        let paris = p(48.8566, 2.3522);
        let d = londres.distance_m(&paris);
        assert!(d > 342_000.0 && d < 345_000.0);
        assert_eq!(londres.distance_m(&londres), 0.0);
        let meia_volta = p(0.0, 0.0).distance_m(&p(0.0, 180.0));
        assert!((meia_volta - std::f64::consts::PI * EARTH_RADIUS_M).abs() < 1.0);
    }

    #[test]
    fn haversine_atravessa_antimeridiano() {
        let d = p(0.0, 179.5).distance_m(&p(0.0, -179.5));
        assert!((d - 111_195.08).abs() < 5.0);
    }

    #[test]
    fn rumo_cardeais() {
        let o = p(0.0, 0.0);
        assert!((o.bearing_deg(&p(1.0, 0.0)) - 0.0).abs() < 1e-9);
        assert!((o.bearing_deg(&p(0.0, 1.0)) - 90.0).abs() < 1e-9);
        assert!((o.bearing_deg(&p(-1.0, 0.0)) - 180.0).abs() < 1e-9);
        assert!((o.bearing_deg(&p(0.0, -1.0)) - 270.0).abs() < 1e-9);
        assert_eq!(o.bearing_deg(&o), 0.0);
        let b = o.bearing_deg(&p(1.0, -1e-12));
        assert!((0.0..360.0).contains(&b));
    }

    #[test]
    fn destino_ida_e_volta() {
        let a = p(10.0, 20.0);
        let b = a.destination(45.0, 50_000.0).unwrap();
        assert!((a.distance_m(&b) - 50_000.0).abs() < 1.0);
        assert!((a.bearing_deg(&b) - 45.0).abs() < 0.1);
        assert!(a.destination(0.0, -1.0).is_err());
        assert!(a.destination(f64::NAN, 1.0).is_err());
        let c = p(0.0, 179.9).destination(90.0, 50_000.0).unwrap();
        assert!(c.lon() < 0.0);
    }

    #[test]
    fn xyz_ida_e_volta() {
        for &(la, lo) in &[(0.0, 0.0), (45.0, -170.0), (-89.0, 100.0), (90.0, 0.0)] {
            let q = Point::from_xyz(p(la, lo).to_xyz());
            assert!((q.lat() - la).abs() < 1e-9);
            if la.abs() < 90.0 {
                assert!((q.lon() - lo).abs() < 1e-9);
            }
        }
        assert_eq!(Point::from_xyz([0.0, 0.0, 0.0]), Point::default());
    }

    #[test]
    fn bbox_validacao_e_contem() {
        assert!(BoundingBox::new(10.0, 0.0, 0.0, 1.0).is_err());
        assert!(BoundingBox::new(0.0, 100.0, 0.0, 1.0).is_err());
        let b = BoundingBox::new(0.0, 10.0, 20.0, 30.0).unwrap();
        assert!(b.contains(&p(5.0, 25.0)));
        assert!(b.contains(&p(0.0, 20.0)));
        assert!(!b.contains(&p(5.0, 31.0)));
        assert!(!b.contains(&p(11.0, 25.0)));
        assert!((b.width_deg() - 10.0).abs() < 1e-12);
        assert!((b.height_deg() - 10.0).abs() < 1e-12);
    }

    #[test]
    fn bbox_antimeridiano() {
        let b = BoundingBox::new(-10.0, 10.0, 170.0, -170.0).unwrap();
        assert!(b.crosses_antimeridian());
        assert!((b.width_deg() - 20.0).abs() < 1e-12);
        assert!(b.contains(&p(0.0, 175.0)));
        assert!(b.contains(&p(0.0, -175.0)));
        assert!(b.contains(&p(0.0, 180.0)));
        assert!(!b.contains(&p(0.0, 0.0)));
        assert!(!b.contains(&p(0.0, 160.0)));
    }

    #[test]
    fn bbox_de_pontos() {
        let b = BoundingBox::from_points(&[p(1.0, 10.0), p(5.0, 20.0)]).unwrap();
        assert!(!b.crosses_antimeridian());
        assert_eq!((b.west(), b.east()), (10.0, 20.0));
        assert_eq!((b.min_lat(), b.max_lat()), (1.0, 5.0));
        let c = BoundingBox::from_points(&[p(0.0, 179.0), p(1.0, -179.0), p(2.0, 178.0)]).unwrap();
        assert!(c.crosses_antimeridian());
        assert_eq!((c.west(), c.east()), (178.0, -179.0));
        let u = BoundingBox::from_points(&[p(3.0, 7.0)]).unwrap();
        assert_eq!((u.west(), u.east()), (7.0, 7.0));
        assert!(BoundingBox::from_points(&[]).is_err());
    }

    #[test]
    fn bbox_em_torno_de_circulo() {
        let c = p(0.0, 0.0);
        let b = BoundingBox::around(&c, 111_195.0).unwrap();
        assert!((b.max_lat() - 1.0).abs() < 1e-3);
        assert!((b.east() - 1.0).abs() < 1e-3);
        assert!(b.contains(&c.destination(33.0, 111_000.0).unwrap()));
        let ant = BoundingBox::around(&p(0.0, 179.9), 50_000.0).unwrap();
        assert!(ant.crosses_antimeridian());
        assert!(ant.contains(&p(0.0, -179.9)));
        let polo = BoundingBox::around(&p(89.9, 10.0), 50_000.0).unwrap();
        assert_eq!((polo.west(), polo.east()), (-180.0, 180.0));
        assert_eq!(polo.max_lat(), 90.0);
        let mundo = BoundingBox::around(&c, 1e9).unwrap();
        assert_eq!(mundo.width_deg(), 360.0);
        assert!(BoundingBox::around(&c, -1.0).is_err());
        assert!(BoundingBox::around(&c, f64::NAN).is_err());
    }

    #[test]
    fn bbox_intersecao() {
        let a = BoundingBox::new(0.0, 10.0, 170.0, -170.0).unwrap();
        let b = BoundingBox::new(5.0, 15.0, -175.0, -160.0).unwrap();
        let c = BoundingBox::new(5.0, 15.0, 0.0, 10.0).unwrap();
        let d = BoundingBox::new(20.0, 30.0, 175.0, 178.0).unwrap();
        assert!(a.intersects(&b));
        assert!(b.intersects(&a));
        assert!(!a.intersects(&c));
        assert!(!a.intersects(&d));
        assert!(a.intersects(&BoundingBox::new(0.0, 1.0, 175.0, 178.0).unwrap()));
    }

    #[test]
    fn normaliza_longitude() {
        assert_eq!(normalize_lon(190.0), -170.0);
        assert_eq!(normalize_lon(-190.0), 170.0);
        assert_eq!(normalize_lon(180.0), -180.0);
        assert_eq!(normalize_lon(10.0), 10.0);
    }
}
