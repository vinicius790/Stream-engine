//! Demonstração do módulo `geo`: distância, geohash, geofence e trajetória.

use stream_engine::geo::geohash;
use stream_engine::geo::{Fix, Geofence, GridIndex, Point, Polygon, TrajectoryConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sp = Point::new(-23.5505, -46.6333)?;
    let rj = Point::new(-22.9068, -43.1729)?;
    println!(
        "SP-RJ: {:.1} km, rumo {:.1} graus",
        sp.distance_m(&rj) / 1000.0,
        sp.bearing_deg(&rj)
    );
    let h = geohash::encode(sp, 7)?;
    println!("geohash SP: {h}, vizinhos: {:?}", geohash::neighbors(&h)?);

    let mut gf = Geofence::default();
    gf.add_zone(
        "centro",
        Polygon::from_lat_lon(&[
            (-23.5, -46.7),
            (-23.5, -46.6),
            (-23.6, -46.6),
            (-23.6, -46.7),
        ])?,
    )?;
    for (i, pt) in [Point::new(-23.4, -46.65)?, sp, Point::new(-23.7, -46.5)?]
        .iter()
        .enumerate()
    {
        for e in gf.update("caminhao-1", *pt)? {
            println!("passo {i}: {} {:?} {}", e.entity, e.kind, e.zone);
        }
    }

    let mut idx = GridIndex::new(0.05, 1000)?;
    idx.insert(sp, "SP")?;
    idx.insert(rj, "RJ")?;
    let perto = idx.query_radius(&Point::new(-23.5, -46.6)?, 20_000.0)?;
    println!("perto de SP: {} item(ns)", perto.len());

    let fixes: Vec<Fix> = (0..12)
        .map(|i| {
            Fix::new(
                i * 10_000,
                -23.55,
                -46.63 + if i < 6 { i as f64 * 0.001 } else { 0.005 },
            )
        })
        .collect::<Result<_, _>>()?;
    let stats = stream_engine::geo::trajectory::analyze(TrajectoryConfig::default(), &fixes)?;
    println!(
        "trajetoria: {:.0} m, media {:.2} m/s, paradas {}",
        stats.distance_m,
        stats.avg_speed_mps(),
        stats.stops.len()
    );
    Ok(())
}
