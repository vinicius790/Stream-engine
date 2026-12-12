//! Demonstração: join incremental + soma por grupo sobre lotes de
//! inserções/remoções, comparando com a recomputação completa.

use stream_engine::incremental::{
    aggregate, join, Aggregate, GroupAggregate, IncrementalJoin, MaterializedView, ZSet,
};

/// Linhas `((chave, valor), peso)` de um lote.
type Rows = Vec<((u32, i64), i64)>;

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
        std::process::exit(1);
    }
}

fn run() -> stream_engine::incremental::Result<()> {
    // Pedidos (cliente, valor) e clientes (cliente, região-código).
    let mut orders = ZSet::<(u32, i64)>::new();
    let mut customers = ZSet::<(u32, i64)>::new();
    let mut j = IncrementalJoin::<u32, i64, i64>::default();
    let mut sum = GroupAggregate::<i64>::with_default_limit(Aggregate::Sum);
    let mut view = MaterializedView::<(i64, i64)>::default();

    let batches: Vec<(Rows, Rows)> = vec![
        (vec![((1, 10), 1), ((2, 20), 1)], vec![((1, 100), 1)]),
        (vec![((1, 5), 1)], vec![((2, 100), 1), ((3, 200), 1)]),
        (vec![((2, 20), -1), ((3, 7), 1)], vec![((1, 100), -1)]),
        (vec![((1, 10), -1)], vec![((1, 200), 1)]),
    ];
    for (i, (da, db)) in batches.into_iter().enumerate() {
        let da = ZSet::from_pairs(da)?;
        let db = ZSet::from_pairs(db)?;
        orders = orders.add(&da)?;
        customers = customers.add(&db)?;
        // Projeta o join em (região, valor) e agrega a soma por região.
        let joined = j.step(&da, &db)?.map(|&(_, v, region)| (region, v))?;
        view.apply(&sum.step(&joined)?)?;
        let full = join(&orders, &customers)?.map(|&(_, v, region)| (region, v))?;
        let ok = view.matches(&aggregate(&full, Aggregate::Sum)?);
        println!(
            "lote {i}: delta de saída={} linhas, vista={:?}, igual à recomputação={ok}",
            joined.len(),
            view.rows()
        );
    }
    Ok(())
}
