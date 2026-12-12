//! Demonstração: três réplicas editam um carrinho (ORMap de contadores) e um
//! conjunto de tags; deltas chegam fora de ordem e as réplicas convergem.

use std::error::Error;
use stream_engine::crdt::{to_bytes, Crdt, DeltaBuffer, GCounter, ORMap, ORSet};

fn main() -> Result<(), Box<dyn Error>> {
    let mut carts: Vec<ORMap<String, GCounter>> = vec![ORMap::new(), ORMap::new(), ORMap::new()];
    let mut tags: Vec<ORSet<String>> = vec![ORSet::new(), ORSet::new(), ORSet::new()];
    let ids = ["r0", "r1", "r2"];
    let mut cart_deltas = Vec::new();
    let mut tag_deltas = Vec::new();

    for (i, id) in ids.iter().enumerate() {
        for item in ["maca", "pera", "uva"].iter().take(i + 1) {
            let d = carts[i].apply(id, item.to_string(), |cur| {
                let mut g = cur.cloned().unwrap_or_default();
                g.inc(id, 2)
            })?;
            cart_deltas.push(d);
        }
        tag_deltas.push(tags[i].add(id, format!("tag-{i}"))?);
    }
    // r0 remove "maca" sem ter visto as escritas das outras réplicas.
    cart_deltas.push(carts[0].remove(&"maca".to_string()));
    tag_deltas.push(tags[1].remove(&"tag-0".to_string()));

    // Entrega em ordem inversa e com duplicatas.
    let mut buf = DeltaBuffer::new();
    for d in cart_deltas.iter().rev().chain(cart_deltas.iter()) {
        buf.push(d);
    }
    let batch = buf.take().ok_or("buffer vazio")?;
    for c in carts.iter_mut() {
        c.merge(&batch);
    }
    for d in tag_deltas.iter().rev() {
        for t in tags.iter_mut() {
            t.merge(d);
        }
    }

    let converged = carts.windows(2).all(|w| w[0] == w[1]) && tags.windows(2).all(|w| w[0] == w[1]);
    println!("convergiu: {converged}");
    println!("carrinho: {:?}", carts[0].value());
    println!("tags: {:?}", tags[0].value());
    println!("estado serializado: {} bytes", to_bytes(&carts[0])?.len());
    Ok(())
}
