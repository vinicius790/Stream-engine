//! Índice espacial de grade uniforme e junção espacial de fluxos.
//!
//! O índice divide o globo em células de `cell_deg` graus. Consultas por raio
//! visitam apenas células candidatas (no máximo as ocupadas) e filtram por haversine.
//! O número de itens é limitado por configuração.

use std::collections::BTreeMap;

use super::error::{GeoError, Result};
use super::point::{normalize_lon, BoundingBox, Point};

/// Resultado de uma consulta por raio.
#[derive(Debug, Clone, PartialEq)]
pub struct Neighbor<'a, T> {
    /// Identificador de inserção do item.
    pub id: usize,
    /// Posição do item.
    pub point: Point,
    /// Valor associado.
    pub value: &'a T,
    /// Distância ao centro da consulta, em metros.
    pub distance_m: f64,
}

/// Índice de grade uniforme sobre latitude/longitude.
#[derive(Debug, Clone, PartialEq)]
pub struct GridIndex<T> {
    cell_deg: f64,
    nrows: i64,
    ncols: i64,
    max_items: usize,
    items: Vec<(Point, T)>,
    cells: BTreeMap<(i64, i64), Vec<usize>>,
}

impl<T> GridIndex<T> {
    /// Cria um índice com células de `cell_deg` graus (`0.0001..=90`) e capacidade máxima.
    pub fn new(cell_deg: f64, max_items: usize) -> Result<Self> {
        if !cell_deg.is_finite() || !(0.0001..=90.0).contains(&cell_deg) {
            return Err(GeoError::InvalidParameter(
                "cell_deg deve estar em [0.0001, 90]".into(),
            ));
        }
        Ok(Self {
            cell_deg,
            nrows: (180.0 / cell_deg).ceil() as i64,
            ncols: (360.0 / cell_deg).ceil() as i64,
            max_items,
            items: Vec::new(),
            cells: BTreeMap::new(),
        })
    }

    /// Número de itens.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Indica se o índice está vazio.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Remove todos os itens.
    pub fn clear(&mut self) {
        self.items.clear();
        self.cells.clear();
    }

    /// Item por id.
    pub fn get(&self, id: usize) -> Option<(&Point, &T)> {
        self.items.get(id).map(|(p, v)| (p, v))
    }

    fn row(&self, lat: f64) -> i64 {
        (((lat + 90.0) / self.cell_deg).floor() as i64).clamp(0, self.nrows - 1)
    }

    fn col(&self, lon: f64) -> i64 {
        (((lon + 180.0) / self.cell_deg).floor() as i64).clamp(0, self.ncols - 1)
    }

    /// Insere um item e devolve seu id.
    pub fn insert(&mut self, point: Point, value: T) -> Result<usize> {
        if self.items.len() >= self.max_items {
            return Err(GeoError::CapacityExceeded {
                limit: self.max_items,
            });
        }
        let id = self.items.len();
        let key = (self.row(point.lat()), self.col(normalize_lon(point.lon())));
        self.cells.entry(key).or_default().push(id);
        self.items.push((point, value));
        Ok(id)
    }

    /// Itens a até `radius_m` metros de `center`, ordenados por distância e depois por id.
    pub fn query_radius(&self, center: &Point, radius_m: f64) -> Result<Vec<Neighbor<'_, T>>> {
        let bbox = BoundingBox::around(center, radius_m)?;
        let (r0, r1) = (self.row(bbox.min_lat()), self.row(bbox.max_lat()));
        let mut ranges: Vec<(i64, i64)> = bbox
            .segments()
            .iter()
            .map(|&(a, b)| (self.col(a), self.col(b)))
            .collect();
        if bbox.segments().iter().any(|&(_, b)| b >= 180.0) {
            ranges.push((0, 0));
        }
        let mut ids: Vec<usize> = Vec::new();
        if ((r1 - r0 + 1) as usize) > self.cells.len() {
            for (&(r, c), v) in &self.cells {
                if r >= r0 && r <= r1 && ranges.iter().any(|&(a, b)| c >= a && c <= b) {
                    ids.extend_from_slice(v);
                }
            }
        } else {
            for r in r0..=r1 {
                for &(a, b) in &ranges {
                    for v in self.cells.range((r, a)..=(r, b)).map(|(_, v)| v) {
                        ids.extend_from_slice(v);
                    }
                }
            }
        }
        ids.sort_unstable();
        ids.dedup();
        let mut out: Vec<Neighbor<'_, T>> = ids
            .into_iter()
            .filter_map(|id| {
                let (p, v) = &self.items[id];
                let d = center.distance_m(p);
                (d <= radius_m).then_some(Neighbor {
                    id,
                    point: *p,
                    value: v,
                    distance_m: d,
                })
            })
            .collect();
        out.sort_by(|a, b| a.distance_m.total_cmp(&b.distance_m).then(a.id.cmp(&b.id)));
        Ok(out)
    }
}

/// Par resultante da junção: evento do fluxo e ponto de referência próximo.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinedPair<'a, T, V> {
    /// Valor do evento do fluxo.
    pub event: V,
    /// Posição do evento.
    pub event_point: Point,
    /// Valor da referência.
    pub reference: &'a T,
    /// Posição da referência.
    pub reference_point: Point,
    /// Distância entre ambos, em metros.
    pub distance_m: f64,
}

/// Junção espacial: associa eventos a pontos de referência dentro de um raio.
#[derive(Debug, Clone, PartialEq)]
pub struct SpatialJoin<T> {
    index: GridIndex<T>,
    radius_m: f64,
}

impl<T> SpatialJoin<T> {
    /// Cria a junção com raio em metros e limite de referências.
    pub fn new(cell_deg: f64, radius_m: f64, max_refs: usize) -> Result<Self> {
        if !radius_m.is_finite() || radius_m < 0.0 {
            return Err(GeoError::InvalidParameter(
                "raio deve ser finito e >= 0".into(),
            ));
        }
        Ok(Self {
            index: GridIndex::new(cell_deg, max_refs)?,
            radius_m,
        })
    }

    /// Adiciona um ponto de referência.
    pub fn add_reference(&mut self, point: Point, payload: T) -> Result<usize> {
        self.index.insert(point, payload)
    }

    /// Número de referências.
    pub fn reference_count(&self) -> usize {
        self.index.len()
    }

    /// Referências dentro do raio de `p`, da mais próxima à mais distante.
    pub fn probe(&self, p: &Point) -> Vec<Neighbor<'_, T>> {
        self.index
            .query_radius(p, self.radius_m)
            .unwrap_or_default()
    }

    /// Junta preguiçosamente um fluxo de `(posição, evento)` com as referências.
    pub fn join<'a, V, I>(&'a self, events: I) -> impl Iterator<Item = JoinedPair<'a, T, V>> + 'a
    where
        V: Clone + 'a,
        I: IntoIterator<Item = (Point, V)>,
        I::IntoIter: 'a,
    {
        events.into_iter().flat_map(move |(p, v)| {
            self.probe(&p).into_iter().map(move |n| JoinedPair {
                event: v.clone(),
                event_point: p,
                reference: n.value,
                reference_point: n.point,
                distance_m: n.distance_m,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(lat: f64, lon: f64) -> Point {
        Point::new(lat, lon).unwrap()
    }

    #[test]
    fn parametros_invalidos() {
        assert!(GridIndex::<u8>::new(0.0, 10).is_err());
        assert!(GridIndex::<u8>::new(100.0, 10).is_err());
        assert!(GridIndex::<u8>::new(f64::NAN, 10).is_err());
        assert!(SpatialJoin::<u8>::new(1.0, -1.0, 10).is_err());
        let g = GridIndex::<u8>::new(1.0, 10).unwrap();
        assert!(g.query_radius(&p(0.0, 0.0), -5.0).is_err());
    }

    #[test]
    fn consulta_por_raio_ordenada() {
        let mut g = GridIndex::new(0.5, 100).unwrap();
        g.insert(p(0.0, 0.02), "b").unwrap();
        g.insert(p(0.0, 0.01), "a").unwrap();
        g.insert(p(0.0, 1.0), "longe").unwrap();
        let r = g.query_radius(&p(0.0, 0.0), 5_000.0).unwrap();
        let vals: Vec<&str> = r.iter().map(|n| *n.value).collect();
        assert_eq!(vals, vec!["a", "b"]);
        assert!(r[0].distance_m < r[1].distance_m);
        assert_eq!(g.len(), 3);
        assert_eq!(g.get(2).unwrap().1, &"longe");
        assert!(g.get(9).is_none());
    }

    #[test]
    fn igual_a_forca_bruta() {
        let mut g = GridIndex::new(0.25, 1000).unwrap();
        let mut pts = Vec::new();
        for i in 0..200u32 {
            let lat = -5.0 + (i % 20) as f64 * 0.37;
            let lon = 30.0 + (i / 20) as f64 * 0.41;
            let pt = p(lat, lon);
            pts.push(pt);
            g.insert(pt, i).unwrap();
        }
        let c = p(-1.3, 31.2);
        for raio in [1_000.0, 30_000.0, 100_000.0, 500_000.0] {
            let r = g.query_radius(&c, raio).unwrap();
            let mut esperado: Vec<usize> = (0..pts.len())
                .filter(|&i| c.distance_m(&pts[i]) <= raio)
                .collect();
            let mut obtido: Vec<usize> = r.iter().map(|n| n.id).collect();
            esperado.sort_unstable();
            obtido.sort_unstable();
            assert_eq!(obtido, esperado, "raio {raio}");
        }
    }

    #[test]
    fn antimeridiano_e_polo() {
        let mut g = GridIndex::new(1.0, 100).unwrap();
        g.insert(p(0.0, 179.9), 1).unwrap();
        g.insert(p(0.0, -179.9), 2).unwrap();
        g.insert(p(0.0, 180.0), 3).unwrap();
        g.insert(p(0.0, 0.0), 4).unwrap();
        let r = g.query_radius(&p(0.0, 179.95), 30_000.0).unwrap();
        let mut ids: Vec<i32> = r.iter().map(|n| *n.value).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 3]);
        g.insert(p(89.9, 10.0), 5).unwrap();
        g.insert(p(89.9, -170.0), 6).unwrap();
        let r = g.query_radius(&p(90.0, 0.0), 50_000.0).unwrap();
        assert_eq!(r.len(), 2);
    }

    #[test]
    fn capacidade_e_limpeza() {
        let mut g = GridIndex::new(1.0, 1).unwrap();
        g.insert(p(1.0, 1.0), ()).unwrap();
        assert_eq!(
            g.insert(p(2.0, 2.0), ()),
            Err(GeoError::CapacityExceeded { limit: 1 })
        );
        g.clear();
        assert!(g.is_empty());
        assert!(g.insert(p(2.0, 2.0), ()).is_ok());
    }

    #[test]
    fn juncao_espacial() {
        let mut j = SpatialJoin::new(0.1, 1_000.0, 10).unwrap();
        j.add_reference(p(0.0, 0.0), "loja-1").unwrap();
        j.add_reference(p(0.0, 0.005), "loja-2").unwrap();
        j.add_reference(p(10.0, 10.0), "loja-3").unwrap();
        assert_eq!(j.reference_count(), 3);
        let eventos = vec![
            (p(0.0, 0.001), "e1"),
            (p(5.0, 5.0), "e2"),
            (p(10.0, 10.001), "e3"),
        ];
        let pares: Vec<_> = j.join(eventos).collect();
        let resumo: Vec<(&str, &str)> = pares.iter().map(|x| (x.event, *x.reference)).collect();
        assert_eq!(
            resumo,
            vec![("e1", "loja-1"), ("e1", "loja-2"), ("e3", "loja-3")]
        );
        assert!(pares[0].distance_m < 200.0);
        assert!(j.probe(&p(-40.0, 100.0)).is_empty());
    }

    #[test]
    fn juncao_respeita_limite_de_referencias() {
        let mut j = SpatialJoin::new(1.0, 10.0, 1).unwrap();
        j.add_reference(p(0.0, 0.0), 1).unwrap();
        assert!(j.add_reference(p(1.0, 1.0), 2).is_err());
    }
}
