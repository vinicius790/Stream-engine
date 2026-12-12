//! Testes de integração do formato colunar SEF.

use std::io::Cursor;
use stream_engine::format::{
    DataType, Encoding, Field, FormatError, Predicate, ReadLimits, ScanOptions, Schema, SefReader,
    SefWriter, Value, WriterOptions,
};

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("score", DataType::Float64, true),
        Field::new("ok", DataType::Bool, false),
        Field::new("city", DataType::Utf8, true),
    ])
    .unwrap()
}

fn rows(n: i64) -> Vec<Vec<Value>> {
    (0..n)
        .map(|i| {
            vec![
                Value::Int64(i),
                if i % 7 == 0 {
                    Value::Null
                } else {
                    Value::Float64(i as f64 / 2.0)
                },
                Value::Bool(i < n / 2),
                if i % 11 == 0 {
                    Value::Null
                } else {
                    Value::Utf8(["sp", "rj", "mg"][(i % 3) as usize].to_string())
                },
            ]
        })
        .collect()
}

fn build(n: i64, group: usize) -> (Vec<u8>, Vec<Vec<Value>>) {
    let data = rows(n);
    let o = WriterOptions {
        row_group_size: group,
        ..WriterOptions::default()
    };
    let mut w = SefWriter::new(Vec::new(), schema(), o).unwrap();
    for r in &data {
        w.write_row(r).unwrap();
    }
    (w.finish().unwrap().0, data)
}

#[test]
fn full_roundtrip_preserves_rows() {
    let (bytes, data) = build(1000, 128);
    let mut r = SefReader::open(Cursor::new(bytes)).unwrap();
    assert_eq!(r.meta().total_rows(), 1000);
    let res = r.scan(&ScanOptions::default()).unwrap();
    let got: Vec<Vec<Value>> = res.batches.iter().flat_map(|b| b.rows()).collect();
    assert_eq!(got, data);
}

#[test]
fn chooses_expected_encodings() {
    let (bytes, _) = build(1000, 1000);
    let r = SefReader::open(Cursor::new(bytes)).unwrap();
    let enc: Vec<Encoding> = r.meta().row_groups[0]
        .columns
        .iter()
        .map(|c| c.encoding)
        .collect();
    assert_eq!(enc[0], Encoding::Plain);
    assert_eq!(enc[2], Encoding::Rle);
    assert_eq!(enc[3], Encoding::Dictionary);
}

#[test]
fn pushdown_skips_and_filters_exactly() {
    let (bytes, data) = build(1000, 100);
    let mut r = SefReader::open(Cursor::new(bytes)).unwrap();
    let o = ScanOptions::default()
        .project(&["id", "city"])
        .filter(Predicate::between(
            "id",
            Value::Int64(250),
            Value::Int64(260),
        ))
        .filter(Predicate::gt("id", Value::Int64(254)));
    let res = r.scan(&o).unwrap();
    assert_eq!(res.stats.row_groups_read, 1);
    assert_eq!(res.stats.row_groups_skipped, 9);
    assert_eq!(res.stats.rows_matched, 6);
    let expect: Vec<Value> = data[255..=260].iter().map(|r| r[0].clone()).collect();
    assert_eq!(res.batches[0].column("id").unwrap().values, expect);
    assert!(res.batches[0].column("score").is_none());

    let eq = ScanOptions::default().filter(Predicate::eq("id", Value::Int64(5000)));
    let res = r.scan(&eq).unwrap();
    assert_eq!(res.stats.row_groups_skipped, 10);
    assert!(res.batches.is_empty());

    let lt = ScanOptions::default().filter(Predicate::lt("id", Value::Int64(100)));
    assert_eq!(r.scan(&lt).unwrap().stats.row_groups_read, 1);
}

#[test]
fn null_and_string_predicates() {
    let (bytes, data) = build(300, 50);
    let mut r = SefReader::open(Cursor::new(bytes)).unwrap();
    let o = ScanOptions::default().filter(Predicate::eq("city", Value::Utf8("rj".into())));
    let res = r.scan(&o).unwrap();
    let want = data
        .iter()
        .filter(|r| r[3] == Value::Utf8("rj".into()))
        .count();
    assert_eq!(res.stats.rows_matched as usize, want);
}

#[test]
fn rejects_corruption() {
    let (bytes, _) = build(300, 50);
    for n in 0..bytes.len() {
        assert!(SefReader::open(Cursor::new(bytes[..n].to_vec())).is_err());
    }
    let mut bad = bytes.clone();
    bad[1] = b'Z';
    assert!(matches!(
        SefReader::open(Cursor::new(bad)),
        Err(FormatError::BadMagic)
    ));
    let mut flip = bytes.clone();
    flip[20] ^= 1;
    let mut r = SefReader::open(Cursor::new(flip)).unwrap();
    assert!(matches!(
        r.scan(&ScanOptions::default()),
        Err(FormatError::Checksum(_))
    ));
    // Qualquer bit alterado no arquivo inteiro nunca deve causar panic.
    for i in (0..bytes.len()).step_by(7) {
        let mut m = bytes.clone();
        m[i] ^= 0x55;
        if let Ok(mut rd) = SefReader::open(Cursor::new(m)) {
            let _ = rd.scan(&ScanOptions::default());
        }
    }
}

#[test]
fn limits_are_enforced() {
    let (bytes, _) = build(300, 50);
    let l = ReadLimits {
        max_row_groups: 2,
        ..ReadLimits::default()
    };
    assert!(SefReader::open_with(Cursor::new(bytes), l).is_err());
}

#[test]
fn works_with_files() {
    let path = std::env::temp_dir().join("sef_integration_test.sef");
    let f = std::fs::File::create(&path).unwrap();
    let mut w = SefWriter::new(
        std::io::BufWriter::new(f),
        schema(),
        WriterOptions::default(),
    )
    .unwrap();
    for r in rows(50) {
        w.write_row(&r).unwrap();
    }
    w.finish().unwrap();
    let mut r = SefReader::open(std::fs::File::open(&path).unwrap()).unwrap();
    assert_eq!(
        r.scan(&ScanOptions::default()).unwrap().stats.rows_matched,
        50
    );
    std::fs::remove_file(&path).unwrap();
}
