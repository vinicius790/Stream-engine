//! Testes de regressão da fronteira C ABI (`se_*`): ponteiros nulos, códigos de
//! agregação inválidos, chave não UTF-8 e contrato de retorno dos códigos documentados.

use std::ffi::{CStr, CString};
use std::os::raw::c_char;

use stream_engine::ffi::{
    se_engine_advance_watermark, se_engine_close_all, se_engine_drain_json, se_engine_free,
    se_engine_ingest, se_engine_new, se_engine_records_in, se_string_free,
};

#[test]
fn new_rejects_non_positive_window() {
    assert!(se_engine_new(0, 1).is_null());
    assert!(se_engine_new(-5, 1).is_null());
}

#[test]
fn new_rejects_unknown_aggregate_codes() {
    for code in [-1, 5, 42, i32::MAX] {
        assert!(se_engine_new(1000, code).is_null(), "agg {code} deveria ser rejeitado");
    }
}

#[test]
fn new_accepts_all_documented_aggregate_codes() {
    for code in 0..=4 {
        let h = se_engine_new(1000, code);
        assert!(!h.is_null(), "agg {code} deveria ser aceito");
        unsafe { se_engine_free(h) };
    }
}

#[test]
fn null_handles_return_error_codes_without_crashing() {
    unsafe {
        let kc = CString::new("k").unwrap();
        assert_eq!(se_engine_ingest(std::ptr::null_mut(), kc.as_ptr(), 1, 0), -1);
        assert_eq!(se_engine_advance_watermark(std::ptr::null_mut(), 0), -1);
        assert_eq!(se_engine_close_all(std::ptr::null_mut()), -1);
        assert!(se_engine_drain_json(std::ptr::null_mut()).is_null());
        assert_eq!(se_engine_records_in(std::ptr::null()), -1);
        se_engine_free(std::ptr::null_mut());
        se_string_free(std::ptr::null_mut());
    }
}

#[test]
fn null_key_is_rejected() {
    let h = se_engine_new(1000, 1);
    unsafe {
        assert_eq!(se_engine_ingest(h, std::ptr::null(), 1, 0), -1);
        se_engine_free(h);
    }
}

#[test]
fn invalid_utf8_key_is_rejected_and_not_counted() {
    let h = se_engine_new(1000, 1);
    let bad: [u8; 3] = [0xFF, 0xFE, 0x00];
    unsafe {
        assert_eq!(se_engine_ingest(h, bad.as_ptr() as *const c_char, 1, 0), -2);
        assert_eq!(se_engine_records_in(h), 0);
        se_engine_free(h);
    }
}

#[test]
fn ingest_counts_records_and_drain_returns_json_matching_emitted_count() {
    let h = se_engine_new(1000, 1);
    let kc = CString::new("sensor:a").unwrap();
    unsafe {
        assert_eq!(se_engine_ingest(h, kc.as_ptr(), 10, 100), 0);
        assert_eq!(se_engine_ingest(h, kc.as_ptr(), 5, 200), 0);
        assert_eq!(se_engine_records_in(h), 2);

        let emitted = se_engine_close_all(h);
        assert!(emitted >= 1, "janela aberta deve ser emitida no close_all");

        let p = se_engine_drain_json(h);
        assert!(!p.is_null());
        let json = CStr::from_ptr(p).to_str().unwrap().to_owned();
        se_string_free(p);

        let parsed: Vec<serde_json::Value> =
            serde_json::from_str(&json).expect("drain_json deve produzir JSON válido");
        assert_eq!(parsed.len() as i64, emitted);
        se_engine_free(h);
    }
}
