//! Fronteira C ABI do motor (`se_*`).
//!
//! Garantias:
//! - Nenhum panic atravessa a fronteira `extern "C"`: cada função captura o panic
//!   e devolve um código de erro (um panic nessa fronteira aborta o processo hospedeiro).
//! - Ponteiros nulos são rejeitados com códigos de erro, nunca desreferenciados.
//! - Um handle não é thread-safe: use-o a partir de uma única thread por vez.
//!
//! Códigos de retorno:
//! - `se_engine_new`: `NULL` se `window_ms <= 0`, se `agg_code` estiver fora de `0..=4`
//!   ou em caso de panic interno.
//! - `se_engine_ingest`: `0` sucesso; `-1` ponteiro nulo; `-2` chave não é UTF-8; `-3` panic interno.
//! - `se_engine_advance_watermark` / `se_engine_close_all`: número de resultados pendentes;
//!   `-1` ponteiro nulo; `-3` panic interno.
//! - `se_engine_records_in`: contagem de registros; `-1` ponteiro nulo; `-3` panic interno.
//! - `se_engine_drain_json`: `NULL` se o ponteiro for nulo ou em caso de panic.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::panic::{AssertUnwindSafe, catch_unwind};

use crate::operator::{AggregateFn, TumblingWindow};
use crate::types::{Offset, Record, WindowResult};

pub struct SeEngineHandle {
    window: TumblingWindow<String>,
    pending: Vec<WindowResult<String, i64>>,
    next_off: u64,
    records_in: u64,
}

/// Código de erro devolvido quando a função captura um panic interno.
const ERR_PANIC: i64 = -3;

#[no_mangle]
pub extern "C" fn se_engine_new(window_ms: i64, agg_code: c_int) -> *mut SeEngineHandle {
    let agg = match agg_code {
        0 => AggregateFn::Count,
        1 => AggregateFn::Sum,
        2 => AggregateFn::Min,
        3 => AggregateFn::Max,
        4 => AggregateFn::Avg,
        _ => return std::ptr::null_mut(),
    };
    if window_ms <= 0 {
        return std::ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| {
        Box::into_raw(Box::new(SeEngineHandle {
            window: TumblingWindow::new(window_ms, agg),
            pending: Vec::new(),
            next_off: 0,
            records_in: 0,
        }))
    }))
    .unwrap_or(std::ptr::null_mut())
}

/// # Safety
/// `ptr` deve ser nulo ou ponteiro válido devolvido por [`se_engine_new`], ainda não liberado.
#[no_mangle]
pub unsafe extern "C" fn se_engine_free(ptr: *mut SeEngineHandle) {
    if ptr.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| drop(Box::from_raw(ptr))));
}

/// # Safety
/// `ptr` deve ser um handle válido de [`se_engine_new`] e `key` deve apontar para uma
/// string C terminada em NUL que permaneça válida durante a chamada.
#[no_mangle]
pub unsafe extern "C" fn se_engine_ingest(
    ptr: *mut SeEngineHandle,
    key: *const c_char,
    value: i64,
    event_time_ms: i64,
) -> c_int {
    if ptr.is_null() || key.is_null() {
        return -1;
    }
    catch_unwind(AssertUnwindSafe(|| {
        let eng = &mut *ptr;
        let Ok(ks) = CStr::from_ptr(key).to_str() else {
            return -2;
        };
        let rec = Record::new(ks.to_string(), value, event_time_ms, Offset::new(0, eng.next_off));
        eng.next_off += 1;
        eng.records_in += 1;
        eng.pending.extend(eng.window.on_record_no_auto_wm(&rec));
        0
    }))
    .unwrap_or(-3)
}

/// # Safety
/// `ptr` deve ser um handle válido de [`se_engine_new`].
#[no_mangle]
pub unsafe extern "C" fn se_engine_advance_watermark(ptr: *mut SeEngineHandle, wm: i64) -> i64 {
    if ptr.is_null() {
        return -1;
    }
    catch_unwind(AssertUnwindSafe(|| {
        let eng = &mut *ptr;
        eng.pending.extend(eng.window.on_watermark(wm));
        eng.pending.len() as i64
    }))
    .unwrap_or(ERR_PANIC)
}

/// # Safety
/// `ptr` deve ser um handle válido de [`se_engine_new`].
#[no_mangle]
pub unsafe extern "C" fn se_engine_close_all(ptr: *mut SeEngineHandle) -> i64 {
    if ptr.is_null() {
        return -1;
    }
    catch_unwind(AssertUnwindSafe(|| {
        let eng = &mut *ptr;
        eng.pending.extend(eng.window.close_all_sorted());
        eng.pending.len() as i64
    }))
    .unwrap_or(ERR_PANIC)
}

/// # Safety
/// `ptr` deve ser um handle válido de [`se_engine_new`]. Libere o retorno com [`se_string_free`].
#[no_mangle]
pub unsafe extern "C" fn se_engine_drain_json(ptr: *mut SeEngineHandle) -> *mut c_char {
    if ptr.is_null() {
        return std::ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| {
        let eng = &mut *ptr;
        let json = serde_json::to_string(&std::mem::take(&mut eng.pending))
            .unwrap_or_else(|_| "[]".into());
        CString::new(json)
            .map(CString::into_raw)
            .unwrap_or(std::ptr::null_mut())
    }))
    .unwrap_or(std::ptr::null_mut())
}

/// # Safety
/// `ptr` deve ser um handle válido de [`se_engine_new`].
#[no_mangle]
pub unsafe extern "C" fn se_engine_records_in(ptr: *const SeEngineHandle) -> i64 {
    if ptr.is_null() {
        return -1;
    }
    catch_unwind(AssertUnwindSafe(|| (*ptr).records_in as i64))
        .unwrap_or(ERR_PANIC)
}

/// # Safety
/// `s` deve ser nulo ou ter sido devolvido por [`se_engine_drain_json`], ainda não liberado.
#[no_mangle]
pub unsafe extern "C" fn se_string_free(s: *mut c_char) {
    if s.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| drop(CString::from_raw(s))));
}
