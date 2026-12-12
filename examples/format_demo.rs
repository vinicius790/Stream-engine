//! Demonstração do formato colunar SEF: escreve, lê com projeção e poda.

use std::io::BufWriter;
use stream_engine::format::{
    DataType, Field, Predicate, ScanOptions, Schema, SefReader, SefWriter, Value, WriterOptions,
};

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("regiao", DataType::Utf8, true),
        Field::new("ativo", DataType::Bool, false),
    ])?;
    let path = std::env::temp_dir().join("sef_demo.sef");
    let opts = WriterOptions {
        row_group_size: 1000,
        ..WriterOptions::default()
    };
    let mut w = SefWriter::new(BufWriter::new(std::fs::File::create(&path)?), schema, opts)?;
    for i in 0..10_000i64 {
        let regiao = if i % 13 == 0 {
            Value::Null
        } else {
            Value::Utf8(["norte", "sul", "leste"][(i % 3) as usize].into())
        };
        w.write_row(&[Value::Int64(i), regiao, Value::Bool(i % 2 == 0)])?;
    }
    let (_, meta) = w.finish()?;
    println!(
        "gravado: {} linhas em {} row groups",
        meta.total_rows(),
        meta.row_groups.len()
    );
    for (f, c) in meta.schema.fields().iter().zip(&meta.row_groups[0].columns) {
        println!(
            "  {:<8} {:?} nulos={}",
            f.name, c.encoding, c.stats.null_count
        );
    }

    let mut r = SefReader::open(std::fs::File::open(&path)?)?;
    let q = ScanOptions::default()
        .project(&["id", "regiao"])
        .filter(Predicate::between(
            "id",
            Value::Int64(4200),
            Value::Int64(4210),
        ))
        .filter(Predicate::eq("regiao", Value::Utf8("sul".into())));
    let res = r.scan(&q)?;
    println!(
        "consulta: {} linhas, lidos={} pulados={}",
        res.stats.rows_matched, res.stats.row_groups_read, res.stats.row_groups_skipped
    );
    for b in &res.batches {
        for row in b.rows() {
            println!("  {row:?}");
        }
    }
    std::fs::remove_file(&path)?;
    Ok(())
}
