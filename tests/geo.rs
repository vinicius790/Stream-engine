//! Teste de integração do módulo `geo`.

use stream_engine::geo::geohash;
use stream_engine::geo::{
    BoundingBox, Fix, GeoEventKind, Geofence, GridIndex, Point, Polygon, PushOutcome, SpatialJoin,
    TrajectoryAnalyzer, TrajectoryConfig,
};

fn p(lat: f64, lon: f64) -> Point {
    Point::new(lat, lon).unwrap()
}

#[test]
fn distancia_e_geohash_consistentes() {
    let a = p(-23.5505, -46.6333);
    let b = p(-22.9068, -43.1729);
    let d = a.distance_m(&b);
    assert!(d > 350_000.0 && d < 365_000.0);
    let h = geohash::encode(a, 8).unwrap();
    let cell = geohash::decode_bbox(&h).unwrap();
    assert!(cell.contains(&a));
    assert!(!cell.contains(&b));
    let viz = geohash::neighbors(&h).unwrap();
    assert!(viz.iter().all(Option::is_some));
}

#[test]
fn geofence_ponta_a_ponta() {
    let mut gf = Geofence::default();
    let poly = Polygon::from_lat_lon(&[(0.0, 0.0), (0.0, 10.0), (10.0, 10.0), (10.0, 0.0)])
        .unwrap()
        .with_hole(vec![p(4.0, 4.0), p(4.0, 6.0), p(6.0, 6.0), p(6.0, 4.0)])
        .unwrap();
    gf.add_zone("zona", poly).unwrap();
    let rota = [
        p(-1.0, -1.0),
        p(2.0, 2.0),
        p(5.0, 5.0),
        p(8.0, 8.0),
        p(20.0, 20.0),
    ];
    let mut tipos = Vec::new();
    for pt in rota {
        for e in gf.update("v1", pt).unwrap() {
            tipos.push(e.kind);
        }
    }
    assert_eq!(
        tipos,
        vec![
            GeoEventKind::Enter,
            GeoEventKind::Exit,
            GeoEventKind::Enter,
            GeoEventKind::Exit
        ]
    );
}

#[test]
fn indice_e_juncao() {
    let mut idx = GridIndex::new(0.1, 100).unwrap();
    idx.insert(p(0.0, 179.99), "a").unwrap();
    idx.insert(p(0.0, -179.99), "b").unwrap();
    assert_eq!(idx.query_radius(&p(0.0, 180.0), 5_000.0).unwrap().len(), 2);
    let mut j = SpatialJoin::new(0.1, 500.0, 10).unwrap();
    j.add_reference(p(1.0, 1.0), "ponto").unwrap();
    let n = j
        .join(vec![(p(1.001, 1.0), 1u8), (p(3.0, 3.0), 2u8)])
        .count();
    assert_eq!(n, 1);
    let bb = BoundingBox::around(&p(0.0, 179.99), 10_000.0).unwrap();
    assert!(bb.crosses_antimeridian());
}

#[test]
fn trajetoria_com_outlier() {
    let mut a = TrajectoryAnalyzer::new(TrajectoryConfig::default()).unwrap();
    assert_eq!(
        a.push(Fix::new(0, 0.0, 0.0).unwrap()),
        PushOutcome::Accepted
    );
    assert_eq!(
        a.push(Fix::new(1_000, 45.0, 90.0).unwrap()),
        PushOutcome::RejectedTeleport
    );
    assert_eq!(
        a.push(Fix::new(10_000, 0.0, 0.001).unwrap()),
        PushOutcome::Accepted
    );
    let s = a.finish();
    assert_eq!(s.rejected_teleport, 1);
    assert!((s.distance_m - 111.195).abs() < 0.5);
}
