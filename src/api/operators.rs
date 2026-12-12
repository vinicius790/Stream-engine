//! Operadores com estado (reduce e janelas tumbling em tempo de evento).

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::sync::Arc;

use super::error::{ApiError, Result};
use super::graph::{boxed, cast, Value};

/// Resultado emitido por uma janela tumbling `[start, end)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Windowed<K, V> {
    /// Chave do grupo.
    pub key: K,
    /// Início da janela (inclusivo, ms).
    pub start: i64,
    /// Fim da janela (exclusivo, ms).
    pub end: i64,
    /// Valor agregado.
    pub value: V,
}

/// Valores somáveis com aritmética saturante para inteiros.
pub trait Additive: Default + Clone {
    /// Soma sem estourar (saturante para inteiros).
    fn add_to(&self, other: &Self) -> Self;
}

macro_rules! additive_int {
    ($($t:ty),*) => {$(
        impl Additive for $t {
            fn add_to(&self, other: &Self) -> Self { self.saturating_add(*other) }
        }
    )*};
}
additive_int!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

impl Additive for f64 {
    fn add_to(&self, other: &Self) -> Self {
        self + other
    }
}
impl Additive for f32 {
    fn add_to(&self, other: &Self) -> Self {
        self + other
    }
}

/// Operador com estado, instanciado uma vez por subtarefa.
pub trait Stateful: Send {
    /// Processa um registro; resultados são acrescentados a `out`.
    fn on_data(&mut self, ts: i64, value: Value, out: &mut Vec<(i64, Value)>) -> Result<()>;
    /// Avança o watermark; resultados disparados são acrescentados a `out`.
    fn on_watermark(&mut self, wm: i64, out: &mut Vec<(i64, Value)>) -> Result<()>;
    /// Número de entradas de estado atualmente retidas.
    fn state_len(&self) -> usize;
    /// Registros descartados por atraso.
    fn late_dropped(&self) -> u64;
}

/// Reduce contínuo por chave: emite o acumulado a cada registro.
pub struct ReduceOp<K, T, F> {
    state: HashMap<K, T>,
    f: Arc<F>,
    cap: usize,
}

impl<K, T, F> ReduceOp<K, T, F> {
    /// Cria o operador com limite de `cap` chaves.
    pub fn new(f: Arc<F>, cap: usize) -> Self {
        Self {
            state: HashMap::new(),
            f,
            cap,
        }
    }
}

impl<K, T, F> Stateful for ReduceOp<K, T, F>
where
    K: Hash + Eq + Clone + Send + 'static,
    T: Clone + Send + 'static,
    F: Fn(T, T) -> T + Send + Sync + 'static,
{
    fn on_data(&mut self, ts: i64, value: Value, out: &mut Vec<(i64, Value)>) -> Result<()> {
        let (k, t) = cast::<(K, T)>(value)?;
        let acc = match self.state.remove(&k) {
            Some(old) => (self.f)(old, t),
            None => t,
        };
        out.push((ts, boxed((k.clone(), acc.clone()))));
        self.state.insert(k, acc);
        if self.state.len() > self.cap {
            return Err(ApiError::StateLimitExceeded(self.cap));
        }
        Ok(())
    }

    fn on_watermark(&mut self, _wm: i64, _out: &mut Vec<(i64, Value)>) -> Result<()> {
        Ok(())
    }

    fn state_len(&self) -> usize {
        self.state.len()
    }

    fn late_dropped(&self) -> u64 {
        0
    }
}

struct WinState<K, A> {
    order: Vec<K>,
    map: HashMap<K, A>,
}

/// Função de inicialização do acumulador.
pub type InitFn<A> = Arc<dyn Fn() -> A + Send + Sync>;
/// Função de acumulação de um registro.
pub type AddFn<A, T> = Arc<dyn Fn(&mut A, &T) + Send + Sync>;

/// Janela tumbling de tempo de evento (agregação por chave).
pub struct WindowOp<K, T, A> {
    size: i64,
    wm: i64,
    cap: usize,
    entries: usize,
    late: u64,
    windows: BTreeMap<i64, WinState<K, A>>,
    init: InitFn<A>,
    add: AddFn<A, T>,
}

impl<K, T, A> WindowOp<K, T, A> {
    /// Cria a janela; `size` deve ser positivo.
    pub fn new(size: i64, cap: usize, init: InitFn<A>, add: AddFn<A, T>) -> Result<Self> {
        if size <= 0 {
            return Err(ApiError::InvalidWindow(size));
        }
        Ok(Self {
            size,
            wm: i64::MIN,
            cap,
            entries: 0,
            late: 0,
            windows: BTreeMap::new(),
            init,
            add,
        })
    }
}

impl<K, T, A> Stateful for WindowOp<K, T, A>
where
    K: Hash + Eq + Clone + Send + 'static,
    T: Send + 'static,
    A: Clone + Send + 'static,
{
    fn on_data(&mut self, ts: i64, value: Value, _out: &mut Vec<(i64, Value)>) -> Result<()> {
        let (k, t) = cast::<(K, T)>(value)?;
        let start = ts
            .div_euclid(self.size)
            .checked_mul(self.size)
            .ok_or(ApiError::Overflow)?;
        let end = start.checked_add(self.size).ok_or(ApiError::Overflow)?;
        if end - 1 <= self.wm {
            self.late = self.late.saturating_add(1);
            return Ok(());
        }
        let ws = self.windows.entry(start).or_insert_with(|| WinState {
            order: Vec::new(),
            map: HashMap::new(),
        });
        if !ws.map.contains_key(&k) {
            ws.order.push(k.clone());
            ws.map.insert(k.clone(), (self.init)());
            self.entries = self.entries.saturating_add(1);
        }
        if let Some(a) = ws.map.get_mut(&k) {
            (self.add)(a, &t);
        }
        if self.entries > self.cap {
            return Err(ApiError::StateLimitExceeded(self.cap));
        }
        Ok(())
    }

    fn on_watermark(&mut self, wm: i64, out: &mut Vec<(i64, Value)>) -> Result<()> {
        if wm > self.wm {
            self.wm = wm;
        }
        while let Some(&start) = self.windows.keys().next() {
            let end = start.checked_add(self.size).ok_or(ApiError::Overflow)?;
            if end - 1 > self.wm {
                break;
            }
            if let Some(ws) = self.windows.remove(&start) {
                self.entries = self.entries.saturating_sub(ws.order.len());
                let WinState { order, mut map } = ws;
                for k in order {
                    if let Some(v) = map.remove(&k) {
                        out.push((
                            end - 1,
                            boxed(Windowed {
                                key: k,
                                start,
                                end,
                                value: v,
                            }),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    fn state_len(&self) -> usize {
        self.entries
    }

    fn late_dropped(&self) -> u64 {
        self.late
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count_op(size: i64, cap: usize) -> Result<WindowOp<&'static str, i32, u64>> {
        WindowOp::new(
            size,
            cap,
            Arc::new(|| 0u64),
            Arc::new(|a: &mut u64, _t: &i32| *a += 1),
        )
    }

    fn results(out: Vec<(i64, Value)>) -> Vec<Windowed<&'static str, u64>> {
        out.into_iter()
            .map(|(_, v)| cast::<Windowed<&'static str, u64>>(v).unwrap())
            .collect()
    }

    #[test]
    fn janela_conta_e_dispara_por_watermark() {
        let mut op = count_op(10, 100).unwrap();
        let mut out = Vec::new();
        for (ts, k) in [(1, "a"), (5, "a"), (7, "b"), (12, "a")] {
            op.on_data(ts, boxed((k, 0i32)), &mut out).unwrap();
        }
        assert!(out.is_empty());
        assert_eq!(op.state_len(), 3);
        op.on_watermark(9, &mut out).unwrap();
        let r = results(std::mem::take(&mut out));
        assert_eq!(
            r,
            vec![
                Windowed {
                    key: "a",
                    start: 0,
                    end: 10,
                    value: 2
                },
                Windowed {
                    key: "b",
                    start: 0,
                    end: 10,
                    value: 1
                }
            ]
        );
        assert_eq!(op.state_len(), 1);
        op.on_watermark(i64::MAX, &mut out).unwrap();
        assert_eq!(results(out).len(), 1);
    }

    #[test]
    fn atrasados_sao_descartados() {
        let mut op = count_op(10, 100).unwrap();
        let mut out = Vec::new();
        op.on_watermark(9, &mut out).unwrap();
        op.on_data(3, boxed(("a", 0i32)), &mut out).unwrap();
        assert_eq!(op.late_dropped(), 1);
        op.on_data(10, boxed(("a", 0i32)), &mut out).unwrap();
        assert_eq!(op.late_dropped(), 1);
        assert_eq!(op.state_len(), 1);
    }

    #[test]
    fn timestamps_negativos_e_limites() {
        let mut op = count_op(10, 100).unwrap();
        let mut out = Vec::new();
        op.on_data(-1, boxed(("a", 0i32)), &mut out).unwrap();
        op.on_watermark(i64::MAX, &mut out).unwrap();
        let r = results(out);
        assert_eq!((r[0].start, r[0].end), (-10, 0));
        let mut op = count_op(10, 100).unwrap();
        assert_eq!(
            op.on_data(i64::MAX, boxed(("a", 0i32)), &mut Vec::new()),
            Err(ApiError::Overflow)
        );
    }

    #[test]
    fn tamanho_invalido_e_limite_de_estado() {
        assert!(matches!(count_op(0, 1), Err(ApiError::InvalidWindow(0))));
        let mut op = count_op(10, 1).unwrap();
        let mut out = Vec::new();
        op.on_data(1, boxed(("a", 0i32)), &mut out).unwrap();
        assert_eq!(
            op.on_data(2, boxed(("b", 0i32)), &mut out),
            Err(ApiError::StateLimitExceeded(1))
        );
    }

    #[test]
    fn tipo_errado_gera_erro() {
        let mut op = count_op(10, 10).unwrap();
        assert!(matches!(
            op.on_data(1, boxed(5u8), &mut Vec::new()),
            Err(ApiError::TypeMismatch(_))
        ));
    }

    #[test]
    fn reduce_emite_acumulado_rolante() {
        let mut op: ReduceOp<&str, i32, _> = ReduceOp::new(Arc::new(|a: i32, b: i32| a + b), 10);
        let mut out = Vec::new();
        for (k, v) in [("a", 1), ("b", 2), ("a", 3)] {
            op.on_data(0, boxed((k, v)), &mut out).unwrap();
        }
        let r: Vec<(&str, i32)> = out
            .into_iter()
            .map(|(_, v)| cast::<(&str, i32)>(v).unwrap())
            .collect();
        assert_eq!(r, vec![("a", 1), ("b", 2), ("a", 4)]);
        assert_eq!(op.state_len(), 2);
        assert_eq!(op.late_dropped(), 0);
    }

    #[test]
    fn reduce_respeita_limite() {
        let mut op: ReduceOp<i32, i32, _> = ReduceOp::new(Arc::new(|a: i32, b: i32| a + b), 1);
        let mut out = Vec::new();
        op.on_data(0, boxed((1, 1)), &mut out).unwrap();
        assert_eq!(
            op.on_data(0, boxed((2, 1)), &mut out),
            Err(ApiError::StateLimitExceeded(1))
        );
    }

    #[test]
    fn additive_satura() {
        assert_eq!(i32::MAX.add_to(&1), i32::MAX);
        assert_eq!(1.5f64.add_to(&1.0), 2.5);
        assert_eq!(3u8.add_to(&4), 7);
    }
}
