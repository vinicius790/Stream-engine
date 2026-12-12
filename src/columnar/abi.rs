//! Abstração StreamBatch e trait ColumnarOperator em conformidade com o Plano Mestre de Arquitetura (Seção 3.4).
//!
//! Oferece processamento em lotes colunares estilo Apache Arrow com zero cópias,
//! suporte à ABI C do Apache Arrow (Arrow C Data Interface standard) sob a feature flag `arrow-columnar`,
//! e fallback puro em Rust com paridade estrutural quando a feature está desativada.

pub use crate::columnar::arrow_batch::RecordBatch;
use crate::columnar::arrow_batch::{
    concat_batches, ColumnArray, ColumnType, FieldSpec, ValidityBitmap,
};
use crate::error::StreamError;
use serde::{Deserialize, Serialize};
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_void};
use std::sync::Arc;

/// Esquema colunar para lotes no modo fallback / núcleo canônico.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub fields: Vec<FieldSpec>,
}

impl Schema {
    /// Cria um novo esquema a partir dos campos especificados.
    pub fn new(fields: Vec<FieldSpec>) -> Self {
        Self { fields }
    }

    /// Retorna os campos presentes no esquema.
    #[inline]
    pub fn fields(&self) -> &[FieldSpec] {
        &self.fields
    }

    /// Retorna o campo correspondente ao índice fornecido.
    #[inline]
    pub fn field(&self, idx: usize) -> Option<&FieldSpec> {
        self.fields.get(idx)
    }

    /// Retorna o número de campos definidos.
    #[inline]
    pub fn num_fields(&self) -> usize {
        self.fields.len()
    }

    /// Indica se o esquema não possui campos.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Localiza o índice de um campo pelo nome.
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }

    /// Converte o esquema em uma referência atômica compartilhada (`SchemaRef`).
    pub fn to_schema_ref(self) -> SchemaRef {
        Arc::new(self)
    }
}

impl From<Vec<FieldSpec>> for Schema {
    fn from(fields: Vec<FieldSpec>) -> Self {
        Self::new(fields)
    }
}

/// Referência contada para um esquema colunar.
pub type SchemaRef = Arc<Schema>;

/// Lote colunar em fluxo (`StreamBatch`), associando um `RecordBatch` colunar
/// a metadados temporais e watermarks determinísticos (Seção 3.4).
#[derive(Debug, Clone, PartialEq)]
pub struct StreamBatch {
    pub schema: SchemaRef,
    pub batch: RecordBatch,
    pub watermark: i64,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
}

impl StreamBatch {
    /// Constrói um novo `StreamBatch` especificando o esquema compartilhado e metadados.
    pub fn new(
        schema: SchemaRef,
        batch: RecordBatch,
        watermark: i64,
        min_timestamp: i64,
        max_timestamp: i64,
    ) -> Self {
        Self {
            schema,
            batch,
            watermark,
            min_timestamp,
            max_timestamp,
        }
    }

    /// Constrói um `StreamBatch` derivando o esquema diretamente do `RecordBatch`.
    pub fn from_batch(
        batch: RecordBatch,
        watermark: i64,
        min_timestamp: i64,
        max_timestamp: i64,
    ) -> Self {
        let schema = Arc::new(Schema::new(batch.schema.clone()));
        Self {
            schema,
            batch,
            watermark,
            min_timestamp,
            max_timestamp,
        }
    }

    /// Retorna o número de linhas contidas no lote colunar.
    #[inline]
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    /// Retorna o número de colunas contidas no lote.
    #[inline]
    pub fn num_columns(&self) -> usize {
        self.batch.num_columns()
    }

    /// Verifica se o lote está vazio (zero linhas).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.num_rows() == 0
    }

    /// Retorna o watermark associado ao lote.
    #[inline]
    pub fn watermark(&self) -> i64 {
        self.watermark
    }

    /// Retorna o timestamp mínimo contido no lote.
    #[inline]
    pub fn min_timestamp(&self) -> i64 {
        self.min_timestamp
    }

    /// Retorna o timestamp máximo contido no lote.
    #[inline]
    pub fn max_timestamp(&self) -> i64 {
        self.max_timestamp
    }

    /// Verifica se o lote é considerado atrasado em relação a um dado watermark.
    #[inline]
    pub fn is_late(&self, current_watermark: i64) -> bool {
        self.max_timestamp < current_watermark
    }

    /// Retorna uma cópia do lote com o watermark atualizado.
    pub fn with_watermark(mut self, wm: i64) -> Self {
        self.watermark = wm;
        self
    }

    /// Retorna uma cópia do lote com os limites de timestamp atualizados.
    pub fn with_timestamps(mut self, min_ts: i64, max_ts: i64) -> Self {
        self.min_timestamp = min_ts;
        self.max_timestamp = max_ts;
        self
    }

    /// Extrai uma fatia contígua de linhas do lote preservando metadados.
    pub fn slice(&self, offset: usize, length: usize) -> Result<Self, StreamError> {
        let sliced = self
            .batch
            .slice(offset, length)
            .map_err(|e| StreamError::Execution(e.to_string()))?;
        Ok(Self {
            schema: Arc::clone(&self.schema),
            batch: sliced,
            watermark: self.watermark,
            min_timestamp: self.min_timestamp,
            max_timestamp: self.max_timestamp,
        })
    }

    /// Filtra as linhas do lote segundo uma máscara booleana vetorizada (`ValidityBitmap`).
    pub fn filter(&self, mask: &ValidityBitmap) -> Result<Self, StreamError> {
        let filtered = self
            .batch
            .filter_by_mask(mask)
            .map_err(|e| StreamError::Execution(e.to_string()))?;
        Ok(Self {
            schema: Arc::clone(&self.schema),
            batch: filtered,
            watermark: self.watermark,
            min_timestamp: self.min_timestamp,
            max_timestamp: self.max_timestamp,
        })
    }

    /// Projeta apenas as colunas especificadas pelos nomes fornecidos.
    pub fn project(&self, column_names: &[&str]) -> Result<Self, StreamError> {
        let projected = self
            .batch
            .project(column_names)
            .map_err(|e| StreamError::Execution(e.to_string()))?;
        let new_schema = Arc::new(Schema::new(projected.schema.clone()));
        Ok(Self {
            schema: new_schema,
            batch: projected,
            watermark: self.watermark,
            min_timestamp: self.min_timestamp,
            max_timestamp: self.max_timestamp,
        })
    }

    /// Serializa o lote em formato binário Arrow IPC alinhado em 8 bytes.
    pub fn to_ipc_bytes(&self) -> Result<Vec<u8>, StreamError> {
        self.batch
            .to_ipc_bytes()
            .map_err(|e| StreamError::Codec(e.to_string()))
    }

    /// Reconstrói um lote a partir de bytes codificados em Arrow IPC.
    pub fn from_ipc_bytes(
        bytes: &[u8],
        watermark: i64,
        min_timestamp: i64,
        max_timestamp: i64,
    ) -> Result<Self, StreamError> {
        let batch =
            RecordBatch::from_ipc_bytes(bytes).map_err(|e| StreamError::Codec(e.to_string()))?;
        Ok(Self::from_batch(
            batch,
            watermark,
            min_timestamp,
            max_timestamp,
        ))
    }
}

/// Trait normativa para operadores de fluxo colunares vetorizados (Seção 3.4).
pub trait ColumnarOperator: Send + Sync {
    /// Processa um lote colunar recebido. Pode emitir zero, um ou mais lotes subsequentes.
    fn process_batch(&mut self, input: StreamBatch) -> Result<Option<StreamBatch>, StreamError>;

    /// Notifica avanço do watermark determinístico para emissão de janelas ou drenagem de filas.
    fn watermark_advance(&mut self, wm: i64) -> Result<Option<StreamBatch>, StreamError>;
}

/// Operador pass-through colunar neutro (identidade).
#[derive(Debug, Default, Clone)]
pub struct PassThroughColumnarOperator {
    pub current_watermark: i64,
}

impl PassThroughColumnarOperator {
    pub fn new() -> Self {
        Self {
            current_watermark: i64::MIN,
        }
    }
}

impl ColumnarOperator for PassThroughColumnarOperator {
    fn process_batch(&mut self, input: StreamBatch) -> Result<Option<StreamBatch>, StreamError> {
        Ok(Some(input))
    }

    fn watermark_advance(&mut self, wm: i64) -> Result<Option<StreamBatch>, StreamError> {
        self.current_watermark = wm;
        Ok(None)
    }
}

/// Operador de filtragem vetorizada baseado em função predicado de lote.
pub struct FilterColumnarOperator<F>
where
    F: Fn(&RecordBatch) -> Result<ValidityBitmap, StreamError> + Send + Sync,
{
    predicate: F,
    current_watermark: i64,
}

impl<F> FilterColumnarOperator<F>
where
    F: Fn(&RecordBatch) -> Result<ValidityBitmap, StreamError> + Send + Sync,
{
    pub fn new(predicate: F) -> Self {
        Self {
            predicate,
            current_watermark: i64::MIN,
        }
    }
}

impl<F> ColumnarOperator for FilterColumnarOperator<F>
where
    F: Fn(&RecordBatch) -> Result<ValidityBitmap, StreamError> + Send + Sync,
{
    fn process_batch(&mut self, input: StreamBatch) -> Result<Option<StreamBatch>, StreamError> {
        let mask = (self.predicate)(&input.batch)?;
        let filtered = input.filter(&mask)?;
        if filtered.is_empty() {
            Ok(None)
        } else {
            Ok(Some(filtered))
        }
    }

    fn watermark_advance(&mut self, wm: i64) -> Result<Option<StreamBatch>, StreamError> {
        self.current_watermark = wm;
        Ok(None)
    }
}

/// Operador colunar de projeção de colunas por nome.
#[derive(Debug, Clone)]
pub struct ProjectColumnarOperator {
    column_names: Vec<String>,
    current_watermark: i64,
}

impl ProjectColumnarOperator {
    pub fn new(column_names: Vec<String>) -> Self {
        Self {
            column_names,
            current_watermark: i64::MIN,
        }
    }
}

impl ColumnarOperator for ProjectColumnarOperator {
    fn process_batch(&mut self, input: StreamBatch) -> Result<Option<StreamBatch>, StreamError> {
        let names: Vec<&str> = self.column_names.iter().map(|s| s.as_str()).collect();
        let projected = input.project(&names)?;
        Ok(Some(projected))
    }

    fn watermark_advance(&mut self, wm: i64) -> Result<Option<StreamBatch>, StreamError> {
        self.current_watermark = wm;
        Ok(None)
    }
}

/// Operador de descarte determinístico de lotes atrasados (`LateDataDropper`).
#[derive(Debug, Default, Clone)]
pub struct LateDataDropperColumnarOperator {
    current_watermark: i64,
    dropped_batches_count: u64,
    dropped_rows_count: u64,
}

impl LateDataDropperColumnarOperator {
    pub fn new() -> Self {
        Self {
            current_watermark: i64::MIN,
            dropped_batches_count: 0,
            dropped_rows_count: 0,
        }
    }

    #[inline]
    pub fn dropped_batches(&self) -> u64 {
        self.dropped_batches_count
    }

    #[inline]
    pub fn dropped_rows(&self) -> u64 {
        self.dropped_rows_count
    }

    #[inline]
    pub fn current_watermark(&self) -> i64 {
        self.current_watermark
    }
}

impl ColumnarOperator for LateDataDropperColumnarOperator {
    fn process_batch(&mut self, input: StreamBatch) -> Result<Option<StreamBatch>, StreamError> {
        if input.is_late(self.current_watermark) {
            self.dropped_batches_count += 1;
            self.dropped_rows_count += input.num_rows() as u64;
            Ok(None)
        } else {
            Ok(Some(input))
        }
    }

    fn watermark_advance(&mut self, wm: i64) -> Result<Option<StreamBatch>, StreamError> {
        if wm > self.current_watermark {
            self.current_watermark = wm;
        }
        Ok(None)
    }
}

/// Operador acumulador de lotes colunares até alcançar um limite alvo de linhas
/// ou até a chegada de um avanço de watermark.
pub struct BatchAccumulatorColumnarOperator {
    target_row_count: usize,
    buffer: Vec<RecordBatch>,
    buffered_rows: usize,
    current_watermark: i64,
    min_ts: i64,
    max_ts: i64,
}

impl BatchAccumulatorColumnarOperator {
    pub fn new(target_row_count: usize) -> Self {
        Self {
            target_row_count,
            buffer: Vec::new(),
            buffered_rows: 0,
            current_watermark: i64::MIN,
            min_ts: i64::MAX,
            max_ts: i64::MIN,
        }
    }

    fn flush(&mut self) -> Result<Option<StreamBatch>, StreamError> {
        if self.buffer.is_empty() {
            return Ok(None);
        }
        let batch_refs: Vec<&RecordBatch> = self.buffer.iter().collect();
        let concatenated =
            concat_batches(&batch_refs).map_err(|e| StreamError::Execution(e.to_string()))?;
        let out_batch = StreamBatch::from_batch(
            concatenated,
            self.current_watermark,
            self.min_ts,
            self.max_ts,
        );
        self.buffer.clear();
        self.buffered_rows = 0;
        self.min_ts = i64::MAX;
        self.max_ts = i64::MIN;
        Ok(Some(out_batch))
    }
}

impl ColumnarOperator for BatchAccumulatorColumnarOperator {
    fn process_batch(&mut self, input: StreamBatch) -> Result<Option<StreamBatch>, StreamError> {
        if input.is_empty() {
            return Ok(None);
        }
        self.min_ts = self.min_ts.min(input.min_timestamp);
        self.max_ts = self.max_ts.max(input.max_timestamp);
        self.current_watermark = self.current_watermark.max(input.watermark);
        self.buffered_rows += input.num_rows();
        self.buffer.push(input.batch);

        if self.buffered_rows >= self.target_row_count {
            self.flush()
        } else {
            Ok(None)
        }
    }

    fn watermark_advance(&mut self, wm: i64) -> Result<Option<StreamBatch>, StreamError> {
        self.current_watermark = self.current_watermark.max(wm);
        self.flush()
    }
}

// =========================================================================
// Apache Arrow C Data Interface ABI (repr(C))
// Em conformidade com a especificação Arrow C ABI:
// https://arrow.apache.org/docs/format/CDataInterface.html
// =========================================================================

/// Estrutura de esquema C ABI do Apache Arrow (`ArrowSchema`).
#[repr(C)]
#[derive(Debug)]
pub struct ArrowSchemaFFI {
    pub format: *const c_char,
    pub name: *const c_char,
    pub metadata: *const c_char,
    pub flags: i64,
    pub n_children: i64,
    pub children: *mut *mut ArrowSchemaFFI,
    pub dictionary: *mut ArrowSchemaFFI,
    pub release: Option<unsafe extern "C" fn(arg1: *mut ArrowSchemaFFI)>,
    pub private_data: *mut c_void,
}

// SAFETY: os ponteiros de `ArrowSchemaFFI` apontam para memória do produtor (C Data Interface).
// Só são desreferenciados em código `unsafe` que respeita o contrato de `release`, e a struct
// não contém estado mutável interno. Transferir/compartilhar a referência é sound sob esse contrato.
unsafe impl Send for ArrowSchemaFFI {}
unsafe impl Sync for ArrowSchemaFFI {}

/// Estrutura de array colunar C ABI do Apache Arrow (`ArrowArray`).
#[repr(C)]
#[derive(Debug)]
pub struct ArrowArrayFFI {
    pub length: i64,
    pub null_count: i64,
    pub offset: i64,
    pub n_buffers: i64,
    pub n_children: i64,
    pub buffers: *mut *const c_void,
    pub children: *mut *mut ArrowArrayFFI,
    pub dictionary: *mut ArrowArrayFFI,
    pub release: Option<unsafe extern "C" fn(arg1: *mut ArrowArrayFFI)>,
    pub private_data: *mut c_void,
}

// SAFETY: mesmo contrato de `ArrowSchemaFFI`: os ponteiros são de propriedade do produtor e só
// são acessados sob o contrato de `release`; não há estado mutável interno não sincronizado.
unsafe impl Send for ArrowArrayFFI {}
unsafe impl Sync for ArrowArrayFFI {}

struct ArrowSchemaPrivate {
    _format: CString,
    _name: Option<CString>,
    children_ptrs: Vec<*mut ArrowSchemaFFI>,
}

unsafe extern "C" fn release_arrow_schema_ffi(schema: *mut ArrowSchemaFFI) {
    if schema.is_null() {
        return;
    }
    let s = &mut *schema;
    if s.release.is_none() {
        return;
    }

    if !s.children.is_null() && s.n_children > 0 {
        let children_slice = std::slice::from_raw_parts_mut(s.children, s.n_children as usize);
        for child_ptr in children_slice.iter_mut() {
            if !child_ptr.is_null() {
                let child = &mut **child_ptr;
                if let Some(child_release) = child.release {
                    child_release(*child_ptr);
                }
                drop(Box::from_raw(*child_ptr));
                *child_ptr = std::ptr::null_mut();
            }
        }
    }

    if !s.private_data.is_null() {
        drop(Box::from_raw(s.private_data as *mut ArrowSchemaPrivate));
        s.private_data = std::ptr::null_mut();
    }

    s.release = None;
}

struct ArrowArrayPrivate {
    buffers_ptrs: Vec<*const c_void>,
    children_ptrs: Vec<*mut ArrowArrayFFI>,
    _owned_payload: Option<Box<OwnedColumnPayload>>,
}

enum OwnedColumnPayload {
    Int64 {
        values: Vec<i64>,
        validity: ValidityBitmap,
    },
    Float64 {
        values: Vec<f64>,
        validity: ValidityBitmap,
    },
    Bool {
        values: ValidityBitmap,
        validity: ValidityBitmap,
    },
    Utf8 {
        offsets: Vec<u32>,
        data: Vec<u8>,
        validity: ValidityBitmap,
    },
}

unsafe extern "C" fn release_arrow_array_ffi(array: *mut ArrowArrayFFI) {
    if array.is_null() {
        return;
    }
    let a = &mut *array;
    if a.release.is_none() {
        return;
    }

    if !a.children.is_null() && a.n_children > 0 {
        let children_slice = std::slice::from_raw_parts_mut(a.children, a.n_children as usize);
        for child_ptr in children_slice.iter_mut() {
            if !child_ptr.is_null() {
                let child = &mut **child_ptr;
                if let Some(child_release) = child.release {
                    child_release(*child_ptr);
                }
                drop(Box::from_raw(*child_ptr));
                *child_ptr = std::ptr::null_mut();
            }
        }
    }

    if !a.private_data.is_null() {
        drop(Box::from_raw(a.private_data as *mut ArrowArrayPrivate));
        a.private_data = std::ptr::null_mut();
    }

    a.release = None;
}

impl Drop for ArrowSchemaFFI {
    fn drop(&mut self) {
        if let Some(release_fn) = self.release {
            unsafe { release_fn(self) };
        }
    }
}

impl Drop for ArrowArrayFFI {
    fn drop(&mut self) {
        if let Some(release_fn) = self.release {
            unsafe { release_fn(self) };
        }
    }
}

/// Exporta um `FieldSpec` para `ArrowSchemaFFI` em conformidade com o formato Arrow.
pub fn export_field_to_arrow_c_abi(field: &FieldSpec) -> ArrowSchemaFFI {
    let format_str = match field.data_type {
        ColumnType::Int64 => "l",
        ColumnType::Float64 => "g",
        ColumnType::Bool => "b",
        ColumnType::Utf8 => "u",
    };
    let format_c = CString::new(format_str).expect("Valid CString format");
    let name_c = CString::new(field.name.clone()).expect("Valid CString name");

    let flags = if field.nullable { 2 } else { 0 }; // ARROW_FLAG_NULLABLE = 2

    let priv_data = Box::new(ArrowSchemaPrivate {
        _format: format_c,
        _name: Some(name_c),
        children_ptrs: Vec::new(),
    });

    let format_ptr = priv_data._format.as_ptr();
    let name_ptr = priv_data
        ._name
        .as_ref()
        .map(|n| n.as_ptr())
        .unwrap_or(std::ptr::null());

    ArrowSchemaFFI {
        format: format_ptr,
        name: name_ptr,
        metadata: std::ptr::null(),
        flags,
        n_children: 0,
        children: std::ptr::null_mut(),
        dictionary: std::ptr::null_mut(),
        release: Some(release_arrow_schema_ffi),
        private_data: Box::into_raw(priv_data) as *mut c_void,
    }
}

/// Exporta um `ColumnArray` para `ArrowArrayFFI` com buffers próprios de duração segura.
pub fn export_column_to_arrow_c_abi(col: &ColumnArray) -> ArrowArrayFFI {
    let length = col.len() as i64;
    let null_count = col.null_count() as i64;

    let owned_payload = Box::new(match col {
        ColumnArray::Int64 { values, validity } => OwnedColumnPayload::Int64 {
            values: values.clone(),
            validity: validity.clone(),
        },
        ColumnArray::Float64 { values, validity } => OwnedColumnPayload::Float64 {
            values: values.clone(),
            validity: validity.clone(),
        },
        ColumnArray::Bool { values, validity } => {
            let mut bool_bitmap = ValidityBitmap::new_all_null(values.len());
            for (i, &b) in values.iter().enumerate() {
                if b {
                    bool_bitmap.set(i, true);
                }
            }
            OwnedColumnPayload::Bool {
                values: bool_bitmap,
                validity: validity.clone(),
            }
        }
        ColumnArray::Utf8 {
            offsets,
            data,
            validity,
        } => OwnedColumnPayload::Utf8 {
            offsets: offsets.clone(),
            data: data.clone(),
            validity: validity.clone(),
        },
    });

    let mut buffers_ptrs = Vec::new();
    match owned_payload.as_ref() {
        OwnedColumnPayload::Int64 { values, validity } => {
            buffers_ptrs.push(validity.bits.as_ptr() as *const c_void);
            buffers_ptrs.push(values.as_ptr() as *const c_void);
        }
        OwnedColumnPayload::Float64 { values, validity } => {
            buffers_ptrs.push(validity.bits.as_ptr() as *const c_void);
            buffers_ptrs.push(values.as_ptr() as *const c_void);
        }
        OwnedColumnPayload::Bool { values, validity } => {
            buffers_ptrs.push(validity.bits.as_ptr() as *const c_void);
            buffers_ptrs.push(values.bits.as_ptr() as *const c_void);
        }
        OwnedColumnPayload::Utf8 {
            offsets,
            data,
            validity,
        } => {
            buffers_ptrs.push(validity.bits.as_ptr() as *const c_void);
            buffers_ptrs.push(offsets.as_ptr() as *const c_void);
            buffers_ptrs.push(data.as_ptr() as *const c_void);
        }
    }

    let mut priv_data = Box::new(ArrowArrayPrivate {
        buffers_ptrs,
        children_ptrs: Vec::new(),
        _owned_payload: Some(owned_payload),
    });

    let buffers = priv_data.buffers_ptrs.as_mut_ptr();
    let n_buffers = priv_data.buffers_ptrs.len() as i64;

    ArrowArrayFFI {
        length,
        null_count,
        offset: 0,
        n_buffers,
        n_children: 0,
        buffers,
        children: std::ptr::null_mut(),
        dictionary: std::ptr::null_mut(),
        release: Some(release_arrow_array_ffi),
        private_data: Box::into_raw(priv_data) as *mut c_void,
    }
}

/// Exporta um `RecordBatch` para par `(ArrowSchemaFFI, ArrowArrayFFI)` padrão C ABI.
pub fn export_record_batch_to_arrow_c_abi(batch: &RecordBatch) -> (ArrowSchemaFFI, ArrowArrayFFI) {
    let mut schema_children: Vec<*mut ArrowSchemaFFI> = Vec::with_capacity(batch.schema.len());
    let mut array_children: Vec<*mut ArrowArrayFFI> = Vec::with_capacity(batch.columns.len());

    for (field, col) in batch.schema.iter().zip(batch.columns.iter()) {
        let child_schema = Box::into_raw(Box::new(export_field_to_arrow_c_abi(field)));
        let child_array = Box::into_raw(Box::new(export_column_to_arrow_c_abi(col)));
        schema_children.push(child_schema);
        array_children.push(child_array);
    }

    let struct_format = CString::new("+s").unwrap();
    let mut schema_priv = Box::new(ArrowSchemaPrivate {
        _format: struct_format,
        _name: None,
        children_ptrs: schema_children,
    });

    let schema_ffi = ArrowSchemaFFI {
        format: schema_priv._format.as_ptr(),
        name: std::ptr::null(),
        metadata: std::ptr::null(),
        flags: 0,
        n_children: schema_priv.children_ptrs.len() as i64,
        children: schema_priv.children_ptrs.as_mut_ptr(),
        dictionary: std::ptr::null_mut(),
        release: Some(release_arrow_schema_ffi),
        private_data: Box::into_raw(schema_priv) as *mut c_void,
    };

    let mut array_priv = Box::new(ArrowArrayPrivate {
        buffers_ptrs: vec![std::ptr::null()],
        children_ptrs: array_children,
        _owned_payload: None,
    });

    let array_ffi = ArrowArrayFFI {
        length: batch.num_rows as i64,
        null_count: 0,
        offset: 0,
        n_buffers: 1,
        n_children: array_priv.children_ptrs.len() as i64,
        buffers: array_priv.buffers_ptrs.as_mut_ptr(),
        children: array_priv.children_ptrs.as_mut_ptr(),
        dictionary: std::ptr::null_mut(),
        release: Some(release_arrow_array_ffi),
        private_data: Box::into_raw(array_priv) as *mut c_void,
    };

    (schema_ffi, array_ffi)
}

/// Reconstrói um `RecordBatch` a partir de estruturas Arrow C ABI importadas.
///
/// # Safety
///
/// `schema` e `array`, todos os ponteiros a que fazem referência e todos os buffers
/// devem obedecer ao contrato Arrow C Data Interface e permanecer válidos durante
/// esta chamada. As contagens e offsets também devem descrever regiões alocadas.
pub unsafe fn import_record_batch_from_arrow_c_abi(
    schema: &ArrowSchemaFFI,
    array: &ArrowArrayFFI,
) -> Result<RecordBatch, StreamError> {
    if schema.format.is_null() {
        return Err(StreamError::Schema("Formato Arrow nulo na C ABI".into()));
    }
    let format_str = unsafe { CStr::from_ptr(schema.format) }
        .to_str()
        .map_err(|e| StreamError::Schema(format!("Formato inválido: {e}")))?;

    if format_str != "+s" {
        return Err(StreamError::Schema(format!(
            "Esperado struct '+s' no root Arrow C ABI, obtido: {format_str}"
        )));
    }

    let n_children = schema.n_children as usize;
    if n_children != array.n_children as usize {
        return Err(StreamError::Schema(format!(
            "Divergência de filhos entre schema ({}) e array ({})",
            n_children, array.n_children
        )));
    }

    let mut fields: Vec<FieldSpec> = Vec::with_capacity(n_children);
    let mut columns: Vec<ColumnArray> = Vec::with_capacity(n_children);
    let _num_rows = array.length as usize;

    let schema_children = unsafe { std::slice::from_raw_parts(schema.children, n_children) };
    let array_children = unsafe { std::slice::from_raw_parts(array.children, n_children) };

    for i in 0..n_children {
        let child_s_ptr = schema_children[i];
        let child_a_ptr = array_children[i];
        if child_s_ptr.is_null() || child_a_ptr.is_null() {
            return Err(StreamError::Schema(
                "Ponteiro de filho nulo na Arrow C ABI".into(),
            ));
        }
        let child_s = unsafe { &*child_s_ptr };
        let child_a = unsafe { &*child_a_ptr };

        let child_format = unsafe { CStr::from_ptr(child_s.format) }
            .to_str()
            .map_err(|e| StreamError::Schema(format!("Formato de campo inválido: {e}")))?;
        let child_name = if child_s.name.is_null() {
            format!("col_{i}")
        } else {
            unsafe { CStr::from_ptr(child_s.name) }
                .to_str()
                .unwrap_or(&format!("col_{i}"))
                .to_string()
        };

        let nullable = (child_s.flags & 2) != 0;
        let col_len = child_a.length as usize;
        let buf_ptrs =
            unsafe { std::slice::from_raw_parts(child_a.buffers, child_a.n_buffers as usize) };

        match child_format {
            "l" => {
                fields.push(FieldSpec::new(child_name, ColumnType::Int64, nullable));
                let val_ptr = buf_ptrs[1] as *const i64;
                let values = if val_ptr.is_null() || col_len == 0 {
                    Vec::new()
                } else {
                    unsafe { std::slice::from_raw_parts(val_ptr, col_len) }.to_vec()
                };
                let validity = if !buf_ptrs[0].is_null() {
                    let num_bytes = col_len.div_ceil(8);
                    let raw_bytes =
                        unsafe { std::slice::from_raw_parts(buf_ptrs[0] as *const u8, num_bytes) };
                    ValidityBitmap {
                        bits: raw_bytes.to_vec(),
                        len: col_len,
                    }
                } else {
                    ValidityBitmap::new_all_valid(col_len)
                };
                columns.push(ColumnArray::Int64 { values, validity });
            }
            "g" => {
                fields.push(FieldSpec::new(child_name, ColumnType::Float64, nullable));
                let val_ptr = buf_ptrs[1] as *const f64;
                let values = if val_ptr.is_null() || col_len == 0 {
                    Vec::new()
                } else {
                    unsafe { std::slice::from_raw_parts(val_ptr, col_len) }.to_vec()
                };
                let validity = if !buf_ptrs[0].is_null() {
                    let num_bytes = col_len.div_ceil(8);
                    let raw_bytes =
                        unsafe { std::slice::from_raw_parts(buf_ptrs[0] as *const u8, num_bytes) };
                    ValidityBitmap {
                        bits: raw_bytes.to_vec(),
                        len: col_len,
                    }
                } else {
                    ValidityBitmap::new_all_valid(col_len)
                };
                columns.push(ColumnArray::Float64 { values, validity });
            }
            "b" => {
                fields.push(FieldSpec::new(child_name, ColumnType::Bool, nullable));
                let bmp_ptr = buf_ptrs[1] as *const u8;
                let mut values = Vec::with_capacity(col_len);
                if !bmp_ptr.is_null() {
                    let num_bytes = col_len.div_ceil(8);
                    let raw_bytes = unsafe { std::slice::from_raw_parts(bmp_ptr, num_bytes) };
                    for idx in 0..col_len {
                        let byte_idx = idx / 8;
                        let bit_idx = idx % 8;
                        values.push((raw_bytes[byte_idx] & (1 << bit_idx)) != 0);
                    }
                } else {
                    values.resize(col_len, false);
                }
                let validity = if !buf_ptrs[0].is_null() {
                    let num_bytes = col_len.div_ceil(8);
                    let raw_bytes =
                        unsafe { std::slice::from_raw_parts(buf_ptrs[0] as *const u8, num_bytes) };
                    ValidityBitmap {
                        bits: raw_bytes.to_vec(),
                        len: col_len,
                    }
                } else {
                    ValidityBitmap::new_all_valid(col_len)
                };
                columns.push(ColumnArray::Bool { values, validity });
            }
            "u" => {
                fields.push(FieldSpec::new(child_name, ColumnType::Utf8, nullable));
                let off_ptr = buf_ptrs[1] as *const u32;
                let data_ptr = buf_ptrs[2] as *const u8;
                let offsets = if off_ptr.is_null() || col_len == 0 {
                    vec![0]
                } else {
                    unsafe { std::slice::from_raw_parts(off_ptr, col_len + 1) }.to_vec()
                };
                let total_data_len = offsets.last().copied().unwrap_or(0) as usize;
                let data = if data_ptr.is_null() || total_data_len == 0 {
                    Vec::new()
                } else {
                    unsafe { std::slice::from_raw_parts(data_ptr, total_data_len) }.to_vec()
                };
                let validity = if !buf_ptrs[0].is_null() {
                    let num_bytes = col_len.div_ceil(8);
                    let raw_bytes =
                        unsafe { std::slice::from_raw_parts(buf_ptrs[0] as *const u8, num_bytes) };
                    ValidityBitmap {
                        bits: raw_bytes.to_vec(),
                        len: col_len,
                    }
                } else {
                    ValidityBitmap::new_all_valid(col_len)
                };
                columns.push(ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                });
            }
            other => {
                return Err(StreamError::Schema(format!(
                    "Tipo Arrow ABI não suportado no fallback: {other}"
                )));
            }
        }
    }

    RecordBatch::try_new(fields, columns).map_err(|e| StreamError::Schema(e.to_string()))
}

// =========================================================================
// Testes Unitários Completos
// =========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_record_batch() -> RecordBatch {
        let schema = vec![
            FieldSpec::new("id", ColumnType::Int64, false),
            FieldSpec::new("temperature", ColumnType::Float64, false),
            FieldSpec::new("active", ColumnType::Bool, false),
            FieldSpec::new("device_name", ColumnType::Utf8, false),
        ];

        let cols = vec![
            ColumnArray::from_i64(&[101, 102, 103, 104]),
            ColumnArray::from_f64(&[23.5, 24.1, 22.8, 26.0]),
            ColumnArray::from_bool(&[true, false, true, true]),
            ColumnArray::from_utf8(&["sensor-a", "sensor-b", "sensor-c", "sensor-d"]),
        ];

        RecordBatch::try_new(schema, cols).unwrap()
    }

    #[test]
    fn test_stream_batch_lifecycle_and_accessors() {
        let batch = create_test_record_batch();
        let stream_batch = StreamBatch::from_batch(batch, 1000, 900, 1100);

        assert_eq!(stream_batch.num_rows(), 4);
        assert_eq!(stream_batch.num_columns(), 4);
        assert!(!stream_batch.is_empty());
        assert_eq!(stream_batch.watermark(), 1000);
        assert_eq!(stream_batch.min_timestamp(), 900);
        assert_eq!(stream_batch.max_timestamp(), 1100);

        // Watermark advance verification
        assert!(!stream_batch.is_late(1050));
        assert!(stream_batch.is_late(1150));

        let updated_wm = stream_batch.clone().with_watermark(1200);
        assert_eq!(updated_wm.watermark(), 1200);

        let updated_ts = stream_batch.clone().with_timestamps(800, 1300);
        assert_eq!(updated_ts.min_timestamp(), 800);
        assert_eq!(updated_ts.max_timestamp(), 1300);
    }

    #[test]
    fn test_stream_batch_slice_filter_project() {
        let batch = create_test_record_batch();
        let stream_batch = StreamBatch::from_batch(batch, 1000, 900, 1100);

        // Slice
        let sliced = stream_batch.slice(1, 2).unwrap();
        assert_eq!(sliced.num_rows(), 2);
        assert_eq!(sliced.watermark(), 1000);

        // Filter: manter linhas 0 e 2
        let mut mask = ValidityBitmap::new_all_null(4);
        mask.set(0, true);
        mask.set(2, true);
        let filtered = stream_batch.filter(&mask).unwrap();
        assert_eq!(filtered.num_rows(), 2);

        // Project: apenas "id" e "device_name"
        let projected = stream_batch.project(&["id", "device_name"]).unwrap();
        assert_eq!(projected.num_columns(), 2);
        assert_eq!(projected.schema.fields()[0].name, "id");
        assert_eq!(projected.schema.fields()[1].name, "device_name");
    }

    #[test]
    fn test_stream_batch_ipc_serialization() {
        let batch = create_test_record_batch();
        let stream_batch = StreamBatch::from_batch(batch, 5000, 4800, 5200);

        let ipc_bytes = stream_batch.to_ipc_bytes().unwrap();
        assert!(!ipc_bytes.is_empty());

        let decoded = StreamBatch::from_ipc_bytes(&ipc_bytes, 5000, 4800, 5200).unwrap();
        assert_eq!(decoded.num_rows(), stream_batch.num_rows());
        assert_eq!(decoded.num_columns(), stream_batch.num_columns());
        assert_eq!(decoded.watermark(), 5000);
        assert_eq!(decoded.min_timestamp(), 4800);
        assert_eq!(decoded.max_timestamp(), 5200);
    }

    #[test]
    fn test_pass_through_columnar_operator() {
        let mut op = PassThroughColumnarOperator::new();
        let batch = create_test_record_batch();
        let stream_batch = StreamBatch::from_batch(batch, 1000, 900, 1100);

        let out = op.process_batch(stream_batch.clone()).unwrap();
        assert!(out.is_some());
        assert_eq!(out.unwrap().num_rows(), 4);

        let wm_out = op.watermark_advance(2000).unwrap();
        assert!(wm_out.is_none());
        assert_eq!(op.current_watermark, 2000);
    }

    #[test]
    fn test_filter_columnar_operator() {
        let mut op = FilterColumnarOperator::new(|batch: &RecordBatch| {
            // Filtrar linhas onde temperature > 23.0
            let temp_col = &batch.columns[1];
            if let ColumnArray::Float64 { values, validity } = temp_col {
                let mut mask = ValidityBitmap::new_all_null(values.len());
                for (i, &temp) in values.iter().enumerate() {
                    if validity.is_valid(i) && temp > 23.0 {
                        mask.set(i, true);
                    }
                }
                Ok(mask)
            } else {
                Err(StreamError::Execution("Coluna incorreta".into()))
            }
        });

        let batch = create_test_record_batch();
        let stream_batch = StreamBatch::from_batch(batch, 1000, 900, 1100);

        let out = op.process_batch(stream_batch).unwrap();
        assert!(out.is_some());
        let res = out.unwrap();
        // 23.5, 24.1, 26.0 devem passar (3 de 4)
        assert_eq!(res.num_rows(), 3);
    }

    #[test]
    fn test_project_columnar_operator() {
        let mut op = ProjectColumnarOperator::new(vec!["id".into(), "active".into()]);
        let batch = create_test_record_batch();
        let stream_batch = StreamBatch::from_batch(batch, 1000, 900, 1100);

        let out = op.process_batch(stream_batch).unwrap().unwrap();
        assert_eq!(out.num_columns(), 2);
        assert_eq!(out.schema.fields()[0].name, "id");
        assert_eq!(out.schema.fields()[1].name, "active");
    }

    #[test]
    fn test_late_data_dropper_columnar_operator() {
        let mut op = LateDataDropperColumnarOperator::new();

        let batch1 = create_test_record_batch();
        let sb1 = StreamBatch::from_batch(batch1, 1000, 900, 1100);

        // Watermark inicial é MIN, logo sb1 passa
        let out1 = op.process_batch(sb1).unwrap();
        assert!(out1.is_some());
        assert_eq!(op.dropped_batches(), 0);

        // Avançar watermark para 1500
        op.watermark_advance(1500).unwrap();

        // Enviar lote com max_timestamp = 1400 (atrasado)
        let batch2 = create_test_record_batch();
        let sb2 = StreamBatch::from_batch(batch2, 1000, 1200, 1400);

        let out2 = op.process_batch(sb2).unwrap();
        assert!(out2.is_none());
        assert_eq!(op.dropped_batches(), 1);
        assert_eq!(op.dropped_rows(), 4);

        // Enviar lote pontual com max_timestamp = 1600
        let batch3 = create_test_record_batch();
        let sb3 = StreamBatch::from_batch(batch3, 1500, 1550, 1600);
        let out3 = op.process_batch(sb3).unwrap();
        assert!(out3.is_some());
        assert_eq!(op.dropped_batches(), 1);
    }

    #[test]
    fn test_batch_accumulator_columnar_operator() {
        // Acumular até atingir 6 linhas
        let mut op = BatchAccumulatorColumnarOperator::new(6);

        let batch1 = create_test_record_batch(); // 4 linhas
        let sb1 = StreamBatch::from_batch(batch1, 1000, 100, 200);

        // Primeiro lote: 4 linhas < 6 -> bufferiza (retorna None)
        let out1 = op.process_batch(sb1).unwrap();
        assert!(out1.is_none());

        let batch2 = create_test_record_batch(); // mais 4 linhas (total 8 >= 6)
        let sb2 = StreamBatch::from_batch(batch2, 1050, 250, 350);

        // Segundo lote atinge 8 linhas -> descarrega lote acumulado
        let out2 = op.process_batch(sb2).unwrap();
        assert!(out2.is_some());
        let accumulated = out2.unwrap();
        assert_eq!(accumulated.num_rows(), 8);
        assert_eq!(accumulated.min_timestamp(), 100);
        assert_eq!(accumulated.max_timestamp(), 350);
        assert_eq!(accumulated.watermark(), 1050);

        // Adiciona 4 linhas novamente e força flush por watermark
        let batch3 = create_test_record_batch();
        let sb3 = StreamBatch::from_batch(batch3, 1100, 400, 450);
        assert!(op.process_batch(sb3).unwrap().is_none());

        let flushed = op.watermark_advance(1200).unwrap();
        assert!(flushed.is_some());
        assert_eq!(flushed.unwrap().num_rows(), 4);
    }

    #[test]
    fn test_arrow_c_abi_export_import_roundtrip() {
        let original_batch = create_test_record_batch();
        let (schema_ffi, array_ffi) = export_record_batch_to_arrow_c_abi(&original_batch);

        assert!(!schema_ffi.format.is_null());
        assert_eq!(schema_ffi.n_children, 4);
        assert_eq!(array_ffi.length, 4);
        assert_eq!(array_ffi.n_children, 4);

        let imported_batch =
            unsafe { import_record_batch_from_arrow_c_abi(&schema_ffi, &array_ffi) }.unwrap();
        assert_eq!(imported_batch.num_rows, original_batch.num_rows);
        assert_eq!(imported_batch.schema.len(), original_batch.schema.len());
        assert_eq!(imported_batch.columns.len(), original_batch.columns.len());

        for i in 0..original_batch.schema.len() {
            assert_eq!(imported_batch.schema[i].name, original_batch.schema[i].name);
            assert_eq!(
                imported_batch.schema[i].data_type,
                original_batch.schema[i].data_type
            );
        }
    }
}
