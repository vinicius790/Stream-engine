//! Geofencing: eventos de entrada e saída de zonas por entidade.
//!
//! O estado (conjunto de zonas em que cada entidade está) é mantido em estruturas
//! ordenadas, o que torna a saída determinística. O número de zonas e de entidades
//! rastreadas é limitado por configuração.

use std::collections::{BTreeMap, BTreeSet};

use super::error::{GeoError, Result};
use super::point::Point;
use super::polygon::Polygon;

/// Limite padrão de zonas.
pub const DEFAULT_MAX_ZONES: usize = 10_000;
/// Limite padrão de entidades rastreadas.
pub const DEFAULT_MAX_ENTITIES: usize = 1_000_000;

/// Tipo de evento de geofence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GeoEventKind {
    /// A entidade entrou na zona.
    Enter,
    /// A entidade saiu da zona.
    Exit,
}

/// Evento de transição de uma entidade em relação a uma zona.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeoEvent {
    /// Identificador da entidade.
    pub entity: String,
    /// Identificador da zona.
    pub zone: String,
    /// Entrada ou saída.
    pub kind: GeoEventKind,
}

/// Conjunto de zonas com rastreamento de presença por entidade.
#[derive(Debug, Clone, PartialEq)]
pub struct Geofence {
    zones: Vec<(String, Polygon)>,
    state: BTreeMap<String, BTreeSet<usize>>,
    max_zones: usize,
    max_entities: usize,
}

impl Default for Geofence {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_ZONES, DEFAULT_MAX_ENTITIES)
    }
}

impl Geofence {
    /// Cria um geofence com limites de zonas e de entidades.
    pub fn new(max_zones: usize, max_entities: usize) -> Self {
        Self {
            zones: Vec::new(),
            state: BTreeMap::new(),
            max_zones,
            max_entities,
        }
    }

    /// Registra uma zona. Falha se o id já existir ou se o limite for atingido.
    pub fn add_zone(&mut self, id: impl Into<String>, polygon: Polygon) -> Result<()> {
        let id = id.into();
        if self.zones.iter().any(|(z, _)| *z == id) {
            return Err(GeoError::Duplicate(id));
        }
        if self.zones.len() >= self.max_zones {
            return Err(GeoError::CapacityExceeded {
                limit: self.max_zones,
            });
        }
        self.zones.push((id, polygon));
        Ok(())
    }

    /// Número de zonas registradas.
    pub fn zone_count(&self) -> usize {
        self.zones.len()
    }

    /// Número de entidades rastreadas.
    pub fn entity_count(&self) -> usize {
        self.state.len()
    }

    /// Zonas em que a entidade está atualmente, na ordem de registro.
    pub fn zones_of(&self, entity: &str) -> Vec<&str> {
        self.state
            .get(entity)
            .map(|s| s.iter().map(|&i| self.zones[i].0.as_str()).collect())
            .unwrap_or_default()
    }

    /// Atualiza a posição da entidade e devolve as transições (saídas antes das entradas).
    ///
    /// A primeira observação de uma entidade dentro de uma zona gera `Enter`.
    pub fn update(&mut self, entity: &str, p: Point) -> Result<Vec<GeoEvent>> {
        if !self.state.contains_key(entity) && self.state.len() >= self.max_entities {
            return Err(GeoError::CapacityExceeded {
                limit: self.max_entities,
            });
        }
        let current: BTreeSet<usize> = self
            .zones
            .iter()
            .enumerate()
            .filter(|(_, (_, poly))| poly.contains(&p))
            .map(|(i, _)| i)
            .collect();
        let previous = self.state.get(entity).cloned().unwrap_or_default();
        let mut events = Vec::new();
        for &i in previous.difference(&current) {
            events.push(self.event(entity, i, GeoEventKind::Exit));
        }
        for &i in current.difference(&previous) {
            events.push(self.event(entity, i, GeoEventKind::Enter));
        }
        self.state.insert(entity.to_string(), current);
        Ok(events)
    }

    /// Remove a entidade, emitindo `Exit` para cada zona em que estava.
    pub fn remove_entity(&mut self, entity: &str) -> Vec<GeoEvent> {
        match self.state.remove(entity) {
            Some(set) => set
                .into_iter()
                .map(|i| self.event(entity, i, GeoEventKind::Exit))
                .collect(),
            None => Vec::new(),
        }
    }

    fn event(&self, entity: &str, zone: usize, kind: GeoEventKind) -> GeoEvent {
        GeoEvent {
            entity: entity.to_string(),
            zone: self.zones[zone].0.clone(),
            kind,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(lat: f64, lon: f64) -> Point {
        Point::new(lat, lon).unwrap()
    }

    fn quad(a: f64, b: f64) -> Polygon {
        Polygon::from_lat_lon(&[(a, a), (a, b), (b, b), (b, a)]).unwrap()
    }

    fn kinds(ev: &[GeoEvent]) -> Vec<(String, GeoEventKind)> {
        ev.iter().map(|e| (e.zone.clone(), e.kind)).collect()
    }

    #[test]
    fn entrada_e_saida() {
        let mut g = Geofence::default();
        g.add_zone("A", quad(0.0, 10.0)).unwrap();
        assert!(g.update("x", p(20.0, 20.0)).unwrap().is_empty());
        let e = g.update("x", p(5.0, 5.0)).unwrap();
        assert_eq!(kinds(&e), vec![("A".into(), GeoEventKind::Enter)]);
        assert_eq!(e[0].entity, "x");
        assert!(g.update("x", p(6.0, 6.0)).unwrap().is_empty());
        assert_eq!(g.zones_of("x"), vec!["A"]);
        let e = g.update("x", p(20.0, 20.0)).unwrap();
        assert_eq!(kinds(&e), vec![("A".into(), GeoEventKind::Exit)]);
        assert!(g.zones_of("x").is_empty());
    }

    #[test]
    fn entidades_independentes_e_zonas_sobrepostas() {
        let mut g = Geofence::default();
        g.add_zone("A", quad(0.0, 10.0)).unwrap();
        g.add_zone("B", quad(5.0, 15.0)).unwrap();
        let e = g.update("x", p(7.0, 7.0)).unwrap();
        assert_eq!(
            kinds(&e),
            vec![
                ("A".into(), GeoEventKind::Enter),
                ("B".into(), GeoEventKind::Enter)
            ]
        );
        // y só entra em B; x segue sem eventos
        let e = g.update("y", p(12.0, 12.0)).unwrap();
        assert_eq!(kinds(&e), vec![("B".into(), GeoEventKind::Enter)]);
        // x vai de A∩B para só B: sai de A
        let e = g.update("x", p(12.0, 12.0)).unwrap();
        assert_eq!(kinds(&e), vec![("A".into(), GeoEventKind::Exit)]);
        assert_eq!(g.entity_count(), 2);
    }

    #[test]
    fn saida_antes_da_entrada_na_mesma_atualizacao() {
        let mut g = Geofence::default();
        g.add_zone("A", quad(0.0, 10.0)).unwrap();
        g.add_zone("B", quad(20.0, 30.0)).unwrap();
        g.update("x", p(5.0, 5.0)).unwrap();
        let e = g.update("x", p(25.0, 25.0)).unwrap();
        assert_eq!(
            kinds(&e),
            vec![
                ("A".into(), GeoEventKind::Exit),
                ("B".into(), GeoEventKind::Enter)
            ]
        );
    }

    #[test]
    fn remocao_emite_saidas() {
        let mut g = Geofence::default();
        g.add_zone("A", quad(0.0, 10.0)).unwrap();
        g.update("x", p(5.0, 5.0)).unwrap();
        let e = g.remove_entity("x");
        assert_eq!(kinds(&e), vec![("A".into(), GeoEventKind::Exit)]);
        assert!(g.remove_entity("x").is_empty());
        assert_eq!(g.entity_count(), 0);
        // reentrada gera Enter de novo
        assert_eq!(g.update("x", p(5.0, 5.0)).unwrap().len(), 1);
    }

    #[test]
    fn limites_e_duplicados() {
        let mut g = Geofence::new(1, 1);
        g.add_zone("A", quad(0.0, 10.0)).unwrap();
        assert_eq!(
            g.add_zone("A", quad(0.0, 1.0)),
            Err(GeoError::Duplicate("A".into()))
        );
        assert_eq!(
            g.add_zone("B", quad(0.0, 1.0)),
            Err(GeoError::CapacityExceeded { limit: 1 })
        );
        g.update("x", p(1.0, 1.0)).unwrap();
        assert_eq!(
            g.update("y", p(1.0, 1.0)),
            Err(GeoError::CapacityExceeded { limit: 1 })
        );
        // entidade já conhecida continua podendo atualizar
        assert!(g.update("x", p(2.0, 2.0)).unwrap().is_empty());
        assert_eq!(g.zone_count(), 1);
    }

    #[test]
    fn zona_com_buraco() {
        let mut g = Geofence::default();
        let poly = quad(0.0, 10.0)
            .with_hole(vec![p(4.0, 4.0), p(4.0, 6.0), p(6.0, 6.0), p(6.0, 4.0)])
            .unwrap();
        g.add_zone("anel", poly).unwrap();
        assert_eq!(g.update("x", p(1.0, 1.0)).unwrap().len(), 1);
        let e = g.update("x", p(5.0, 5.0)).unwrap();
        assert_eq!(kinds(&e), vec![("anel".into(), GeoEventKind::Exit)]);
    }
}
