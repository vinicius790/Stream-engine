//! Motor de Execução Vetorizada e Pipeline Colunar (Vectorized Pipeline Executor).
//!
//! Executa grafos e cadeias de [`ColumnarOperator`] sobre fluxos contínuos de [`StreamBatch`],
//! alavancando processamento em lotes colunares no padrão Apache Arrow com zero cópias,
//! propagação monotônica de watermarks e métricas de desempenho em tempo real.

use crate::columnar::abi::{ColumnarOperator, StreamBatch};
use crate::error::Result;
use std::time::{Duration, Instant};

/// Estatísticas de execução do pipeline colunar vetorizado.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VectorizedExecutionStats {
    /// Quantidade total de lotes colunares processados.
    pub total_batches_in: usize,
    /// Quantidade total de lotes colunares emitidos.
    pub total_batches_out: usize,
    /// Quantidade total de registros (linhas) processados.
    pub total_records_in: usize,
    /// Quantidade total de registros (linhas) emitidos.
    pub total_records_out: usize,
    /// Tempo total acumulado gasto na execução dos operadores.
    pub execution_duration: Duration,
    /// Maior watermark observado na saída do pipeline.
    pub current_watermark: i64,
}

impl VectorizedExecutionStats {
    /// Taxa média de throughput em registros por segundo.
    pub fn records_per_second(&self) -> f64 {
        let secs = self.execution_duration.as_secs_f64();
        if secs > 0.0 {
            self.total_records_in as f64 / secs
        } else {
            0.0
        }
    }
}

/// Pipeline de execução colunar contínua com encadeamento de múltiplos [`ColumnarOperator`].
pub struct VectorizedPipeline {
    stages: Vec<Box<dyn ColumnarOperator>>,
    stats: VectorizedExecutionStats,
}

impl Default for VectorizedPipeline {
    fn default() -> Self {
        Self::new()
    }
}

impl VectorizedPipeline {
    /// Cria um novo pipeline colunar vazio.
    pub fn new() -> Self {
        Self {
            stages: Vec::new(),
            stats: VectorizedExecutionStats::default(),
        }
    }

    /// Adiciona um estágio de operador colunar ao final da cadeia de execução.
    pub fn add_stage<O: ColumnarOperator + 'static>(&mut self, operator: O) -> &mut Self {
        self.stages.push(Box::new(operator));
        self
    }

    /// Retorna a quantidade de operadores encadeados no pipeline.
    #[inline]
    pub fn stage_count(&self) -> usize {
        self.stages.len()
    }

    /// Processa um lote colunar de entrada através de todos os estágios do pipeline.
    pub fn process_batch(&mut self, input: StreamBatch) -> Result<Option<StreamBatch>> {
        self.stats.total_batches_in += 1;
        self.stats.total_records_in += input.num_rows();

        let start = Instant::now();
        let mut current = Some(input);

        for stage in &mut self.stages {
            match current {
                Some(batch) => {
                    current = stage.process_batch(batch)?;
                }
                None => break,
            }
        }

        self.stats.execution_duration += start.elapsed();

        if let Some(ref out) = current {
            self.stats.total_batches_out += 1;
            self.stats.total_records_out += out.num_rows();
            if out.watermark > self.stats.current_watermark {
                self.stats.current_watermark = out.watermark;
            }
        }

        Ok(current)
    }

    /// Avança o watermark global através de todos os estágios do pipeline.
    pub fn advance_watermark(&mut self, wm: i64) -> Result<Vec<StreamBatch>> {
        let start = Instant::now();
        let mut emitted = Vec::new();

        if wm > self.stats.current_watermark {
            self.stats.current_watermark = wm;
        }

        for stage in &mut self.stages {
            if let Some(batch) = stage.watermark_advance(wm)? {
                emitted.push(batch);
            }
        }

        self.stats.execution_duration += start.elapsed();
        Ok(emitted)
    }

    /// Retorna uma referência às estatísticas de execução do pipeline.
    #[inline]
    pub fn stats(&self) -> &VectorizedExecutionStats {
        &self.stats
    }

    /// Reseta as estatísticas acumuladas do pipeline.
    pub fn reset_stats(&mut self) {
        self.stats = VectorizedExecutionStats::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::columnar::abi::{
        BatchAccumulatorColumnarOperator, FilterColumnarOperator, PassThroughColumnarOperator,
        ProjectColumnarOperator,
    };
    use crate::columnar::arrow_batch::{
        ColumnArray, ColumnType, FieldSpec, RecordBatch, ValidityBitmap,
    };

    fn make_test_batch(num_rows: usize, start_val: i64, watermark: i64) -> StreamBatch {
        let mut col_id = Vec::with_capacity(num_rows);
        let mut col_val = Vec::with_capacity(num_rows);
        for i in 0..num_rows {
            col_id.push(i as i64);
            col_val.push(start_val + (i as i64));
        }

        let fields = vec![
            FieldSpec::new("id", ColumnType::Int64, false),
            FieldSpec::new("val", ColumnType::Int64, false),
        ];

        let batch = RecordBatch::try_new(
            fields,
            vec![
                ColumnArray::from_i64(&col_id),
                ColumnArray::from_i64(&col_val),
            ],
        )
        .unwrap();

        StreamBatch::from_batch(batch, watermark, 100, 200)
    }

    #[test]
    fn vectorized_pipeline_passthrough() {
        let mut pipeline = VectorizedPipeline::new();
        pipeline.add_stage(PassThroughColumnarOperator::new());
        assert_eq!(pipeline.stage_count(), 1);

        let batch = make_test_batch(100, 10, 500);
        let out = pipeline.process_batch(batch).unwrap();
        assert!(out.is_some());
        let res = out.unwrap();
        assert_eq!(res.num_rows(), 100);
        assert_eq!(res.watermark, 500);

        assert_eq!(pipeline.stats().total_batches_in, 1);
        assert_eq!(pipeline.stats().total_records_in, 100);
        assert_eq!(pipeline.stats().total_records_out, 100);
        assert_eq!(pipeline.stats().current_watermark, 500);
    }

    #[test]
    fn vectorized_pipeline_filter_and_project() {
        let mut pipeline = VectorizedPipeline::new();
        // Filtra elementos onde 'val' > 15
        pipeline.add_stage(FilterColumnarOperator::new(|batch| {
            let Some(ColumnArray::Int64 { values, validity }) = batch.column(1) else {
                return Err(crate::error::StreamError::Schema(
                    "coluna val deve ser Int64".into(),
                ));
            };
            let mut mask = ValidityBitmap::new_all_null(batch.num_rows());
            for (i, value) in values.iter().enumerate() {
                mask.set(i, validity.is_valid(i) && *value > 15);
            }
            Ok(mask)
        }));
        // Projeta apenas a coluna 1 ('val')
        pipeline.add_stage(ProjectColumnarOperator::new(vec!["val".to_string()]));

        let batch = make_test_batch(10, 10, 1000); // vals de 10 a 19; vals > 15 são 16, 17, 18, 19 (4 itens)
        let out = pipeline.process_batch(batch).unwrap();
        assert!(out.is_some());
        let res = out.unwrap();
        assert_eq!(res.num_rows(), 4);
        assert_eq!(res.num_columns(), 1);
        assert_eq!(res.schema.field(0).unwrap().name, "val");
    }

    #[test]
    fn vectorized_pipeline_accumulator_and_watermark() {
        let mut pipeline = VectorizedPipeline::new();
        pipeline.add_stage(BatchAccumulatorColumnarOperator::new(30));

        // Os dois primeiros lotes permanecem abaixo do alvo de 30 linhas.
        assert!(pipeline
            .process_batch(make_test_batch(10, 1, 100))
            .unwrap()
            .is_none());
        assert!(pipeline
            .process_batch(make_test_batch(10, 11, 200))
            .unwrap()
            .is_none());

        // O terceiro lote atinge o alvo de 30 linhas e dispara.
        let out = pipeline
            .process_batch(make_test_batch(10, 21, 300))
            .unwrap();
        assert!(out.is_some());
        let res = out.unwrap();
        assert_eq!(res.num_rows(), 30);
        assert_eq!(res.watermark, 300);

        // Avanço de watermark
        let flushed = pipeline.advance_watermark(400).unwrap();
        assert_eq!(pipeline.stats().current_watermark, 400);
        assert!(flushed.is_empty());
    }
}
