//! Harness genérico para testar operadores de fluxo de dados.
//!
//! O harness entrega elementos com timestamp, watermarks e avanços de tempo de
//! processamento a um [`HarnessOperator`] e coleta as saídas principais e laterais.

use super::error::{Result, TestkitError};

/// Capacidade padrão (saídas principais + laterais) do coletor.
const DEFAULT_MAX_RECORDS: usize = 1_000_000;

/// Valor com timestamp de evento.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Timestamped<T> {
    /// Valor emitido.
    pub value: T,
    /// Timestamp de evento.
    pub timestamp: i64,
}

/// Registro de saída lateral identificado por uma tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SideRecord<S> {
    /// Tag da saída lateral.
    pub tag: String,
    /// Valor emitido.
    pub value: S,
    /// Timestamp de evento.
    pub timestamp: i64,
}

/// Coletor passado ao operador: acumula saídas e expõe os relógios atuais.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Collector<O, S> {
    outputs: Vec<Timestamped<O>>,
    side: Vec<SideRecord<S>>,
    watermark: i64,
    processing_time: i64,
    max_records: usize,
    overflow: bool,
}

impl<O, S> Collector<O, S> {
    fn new(max_records: usize) -> Self {
        Collector {
            outputs: Vec::new(),
            side: Vec::new(),
            watermark: i64::MIN,
            processing_time: 0,
            max_records,
            overflow: false,
        }
    }

    fn has_room(&self) -> bool {
        self.outputs.len().saturating_add(self.side.len()) < self.max_records
    }

    /// Emite um valor na saída principal.
    pub fn collect(&mut self, value: O, timestamp: i64) {
        if self.has_room() {
            self.outputs.push(Timestamped { value, timestamp });
        } else {
            self.overflow = true;
        }
    }

    /// Emite um valor numa saída lateral.
    pub fn collect_side(&mut self, tag: &str, value: S, timestamp: i64) {
        if self.has_room() {
            self.side.push(SideRecord {
                tag: tag.to_string(),
                value,
                timestamp,
            });
        } else {
            self.overflow = true;
        }
    }

    /// Watermark atual (`i64::MIN` antes do primeiro).
    pub fn watermark(&self) -> i64 {
        self.watermark
    }

    /// Tempo de processamento atual.
    pub fn processing_time(&self) -> i64 {
        self.processing_time
    }
}

/// Operador testável pelo harness.
pub trait HarnessOperator {
    /// Tipo de entrada.
    type In;
    /// Tipo de saída principal.
    type Out;
    /// Tipo das saídas laterais.
    type Side;

    /// Processa um elemento com timestamp de evento.
    fn process_element(
        &mut self,
        value: Self::In,
        timestamp: i64,
        out: &mut Collector<Self::Out, Self::Side>,
    ) -> std::result::Result<(), String>;

    /// Chamado quando o watermark avança.
    fn on_watermark(
        &mut self,
        watermark: i64,
        out: &mut Collector<Self::Out, Self::Side>,
    ) -> std::result::Result<(), String> {
        let _ = (watermark, out);
        Ok(())
    }

    /// Chamado quando o tempo de processamento avança.
    fn on_processing_time(
        &mut self,
        time: i64,
        out: &mut Collector<Self::Out, Self::Side>,
    ) -> std::result::Result<(), String> {
        let _ = (time, out);
        Ok(())
    }
}

/// Harness que conduz um operador e registra tudo o que ele emite.
#[derive(Debug)]
pub struct OperatorHarness<Op: HarnessOperator> {
    op: Op,
    collector: Collector<Op::Out, Op::Side>,
}

impl<Op: HarnessOperator> OperatorHarness<Op> {
    /// Cria o harness com a capacidade padrão.
    pub fn new(op: Op) -> Self {
        Self::with_capacity(op, DEFAULT_MAX_RECORDS)
    }

    /// Cria o harness limitando o total de registros coletados.
    pub fn with_capacity(op: Op, max_records: usize) -> Self {
        OperatorHarness {
            op,
            collector: Collector::new(max_records),
        }
    }

    fn finish(&self) -> Result<()> {
        if self.collector.overflow {
            Err(TestkitError::CapacityExceeded {
                limit: self.collector.max_records,
            })
        } else {
            Ok(())
        }
    }

    /// Entrega um elemento com timestamp de evento.
    pub fn push(&mut self, value: Op::In, timestamp: i64) -> Result<()> {
        self.op
            .process_element(value, timestamp, &mut self.collector)
            .map_err(TestkitError::Operator)?;
        self.finish()
    }

    /// Entrega vários elementos `(valor, timestamp)` em ordem.
    pub fn push_all<I>(&mut self, items: I) -> Result<()>
    where
        I: IntoIterator<Item = (Op::In, i64)>,
    {
        for (v, ts) in items {
            self.push(v, ts)?;
        }
        Ok(())
    }

    /// Avança o watermark; regressão é erro e valor igual é ignorado.
    pub fn push_watermark(&mut self, watermark: i64) -> Result<()> {
        let current = self.collector.watermark;
        if watermark < current {
            return Err(TestkitError::WatermarkRegression {
                current,
                got: watermark,
            });
        }
        if watermark == current {
            return Ok(());
        }
        self.collector.watermark = watermark;
        self.op
            .on_watermark(watermark, &mut self.collector)
            .map_err(TestkitError::Operator)?;
        self.finish()
    }

    /// Avança o tempo de processamento em `delta` (não negativo).
    pub fn advance_processing_time(&mut self, delta: i64) -> Result<()> {
        if delta < 0 {
            return Err(TestkitError::NegativeDuration(delta));
        }
        let next = self
            .collector
            .processing_time
            .checked_add(delta)
            .ok_or(TestkitError::TimeOverflow)?;
        self.collector.processing_time = next;
        self.op
            .on_processing_time(next, &mut self.collector)
            .map_err(TestkitError::Operator)?;
        self.finish()
    }

    /// Watermark atual.
    pub fn watermark(&self) -> i64 {
        self.collector.watermark
    }

    /// Tempo de processamento atual.
    pub fn processing_time(&self) -> i64 {
        self.collector.processing_time
    }

    /// Saídas principais coletadas.
    pub fn outputs(&self) -> &[Timestamped<Op::Out>] {
        &self.collector.outputs
    }

    /// Remove e devolve as saídas principais.
    pub fn take_outputs(&mut self) -> Vec<Timestamped<Op::Out>> {
        std::mem::take(&mut self.collector.outputs)
    }

    /// Todas as saídas laterais coletadas.
    pub fn side_records(&self) -> &[SideRecord<Op::Side>] {
        &self.collector.side
    }

    /// Acesso ao operador.
    pub fn operator(&self) -> &Op {
        &self.op
    }

    /// Acesso mutável ao operador.
    pub fn operator_mut(&mut self) -> &mut Op {
        &mut self.op
    }

    /// Consome o harness e devolve o operador.
    pub fn into_operator(self) -> Op {
        self.op
    }
}

impl<Op> OperatorHarness<Op>
where
    Op: HarnessOperator,
    Op::Out: Clone,
{
    /// Valores das saídas principais (sem timestamps).
    pub fn output_values(&self) -> Vec<Op::Out> {
        self.collector
            .outputs
            .iter()
            .map(|r| r.value.clone())
            .collect()
    }
}

impl<Op> OperatorHarness<Op>
where
    Op: HarnessOperator,
    Op::Side: Clone,
{
    /// Valores da saída lateral `tag`, em ordem de emissão.
    pub fn side_values(&self, tag: &str) -> Vec<Op::Side> {
        self.collector
            .side
            .iter()
            .filter(|r| r.tag == tag)
            .map(|r| r.value.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Janela tumbling que soma valores; atrasados vão para a saída lateral "late".
    struct SumWindow {
        size: i64,
        sums: BTreeMap<i64, i64>,
        ticks: Vec<i64>,
    }

    impl SumWindow {
        fn new(size: i64) -> Self {
            SumWindow {
                size,
                sums: BTreeMap::new(),
                ticks: Vec::new(),
            }
        }
    }

    impl HarnessOperator for SumWindow {
        type In = i64;
        type Out = (i64, i64);
        type Side = i64;

        fn process_element(
            &mut self,
            value: i64,
            ts: i64,
            out: &mut Collector<(i64, i64), i64>,
        ) -> std::result::Result<(), String> {
            if value < 0 {
                return Err("valor negativo".into());
            }
            let start = ts.div_euclid(self.size) * self.size;
            if start.saturating_add(self.size) <= out.watermark() {
                out.collect_side("late", value, ts);
            } else {
                *self.sums.entry(start).or_insert(0) += value;
            }
            Ok(())
        }

        fn on_watermark(
            &mut self,
            wm: i64,
            out: &mut Collector<(i64, i64), i64>,
        ) -> std::result::Result<(), String> {
            let ready: Vec<i64> = self
                .sums
                .keys()
                .copied()
                .filter(|s| s.saturating_add(self.size) <= wm)
                .collect();
            for s in ready {
                if let Some(sum) = self.sums.remove(&s) {
                    out.collect((s, sum), s + self.size - 1);
                }
            }
            Ok(())
        }

        fn on_processing_time(
            &mut self,
            time: i64,
            _out: &mut Collector<(i64, i64), i64>,
        ) -> std::result::Result<(), String> {
            self.ticks.push(time);
            Ok(())
        }
    }

    #[test]
    fn windows_fire_on_watermark() {
        let mut h = OperatorHarness::new(SumWindow::new(10));
        h.push_all([(1, 1), (2, 5), (4, 12)]).unwrap();
        assert!(h.outputs().is_empty());
        h.push_watermark(10).unwrap();
        assert_eq!(h.output_values(), vec![(0, 3)]);
        assert_eq!(h.outputs()[0].timestamp, 9);
        h.push_watermark(25).unwrap();
        assert_eq!(h.output_values(), vec![(0, 3), (10, 4)]);
        assert_eq!(h.take_outputs().len(), 2);
        assert!(h.outputs().is_empty());
    }

    #[test]
    fn late_elements_go_to_side_output() {
        let mut h = OperatorHarness::new(SumWindow::new(10));
        h.push_watermark(20).unwrap();
        h.push(7, 3).unwrap();
        h.push(8, 25).unwrap();
        assert_eq!(h.side_values("late"), vec![7]);
        assert!(h.side_values("other").is_empty());
        assert_eq!(h.side_records()[0].timestamp, 3);
    }

    #[test]
    fn watermark_rules() {
        let mut h = OperatorHarness::new(SumWindow::new(10));
        assert_eq!(h.watermark(), i64::MIN);
        h.push_watermark(5).unwrap();
        h.push_watermark(5).unwrap();
        assert_eq!(
            h.push_watermark(4),
            Err(TestkitError::WatermarkRegression { current: 5, got: 4 })
        );
        assert_eq!(h.watermark(), 5);
    }

    #[test]
    fn processing_time_advances_and_validates() {
        let mut h = OperatorHarness::new(SumWindow::new(10));
        h.advance_processing_time(5).unwrap();
        h.advance_processing_time(0).unwrap();
        assert_eq!(h.processing_time(), 5);
        assert_eq!(h.operator().ticks, vec![5, 5]);
        assert_eq!(
            h.advance_processing_time(-1),
            Err(TestkitError::NegativeDuration(-1))
        );
        h.advance_processing_time(i64::MAX - 5).unwrap();
        assert_eq!(
            h.advance_processing_time(1),
            Err(TestkitError::TimeOverflow)
        );
    }

    #[test]
    fn operator_errors_are_wrapped() {
        let mut h = OperatorHarness::new(SumWindow::new(10));
        assert_eq!(
            h.push(-1, 0),
            Err(TestkitError::Operator("valor negativo".into()))
        );
    }

    #[test]
    fn capacity_is_enforced() {
        let mut h = OperatorHarness::with_capacity(SumWindow::new(1), 2);
        h.push_all([(1, 0), (1, 1), (1, 2)]).unwrap();
        assert_eq!(
            h.push_watermark(10),
            Err(TestkitError::CapacityExceeded { limit: 2 })
        );
        assert_eq!(h.outputs().len(), 2);
    }

    #[test]
    fn operator_accessors() {
        let mut h = OperatorHarness::new(SumWindow::new(4));
        h.operator_mut().size = 8;
        assert_eq!(h.operator().size, 8);
        h.push(2, 1).unwrap();
        let op = h.into_operator();
        assert_eq!(op.sums.get(&0), Some(&2));
    }
}
